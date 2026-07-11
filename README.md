# Async Job Performance Lab: Cron Polling vs. Distributed Queue Workers

An engineering-grade benchmarking system designed to evaluate and compare the latency, throughput, reliability, and resource utilization of two primary background job processing patterns: **Cron-based Database Polling** and **Redis-Backed Message Queues (BullMQ)**.

This system demonstrates advanced distributed systems patterns including **PostgreSQL Advisory Locking**, priority scheduling, concurrency controls, exponential backoff retries, and real-time observability dashboards.

---

## 🗺️ System Architecture

The following diagram illustrates how the system's components interact.

```mermaid
flowchart TD
    Client["Client / Load Generator"] -- "HTTP POST /api/export" --> WebAPI["Web API (Port 3000)"]
    Benchmarking["Benchmarking Tool"] -- "Trigger Experiment" --> WebAPI

    subgraph QueuePathway ["Queue Pathway (Redis Queue)"]
        Redis[("Redis (Port 6379)")]
        Worker["Queue Worker (Concurrency: 3)"]
    end

    subgraph CronPathway ["Cron Pathway (DB Polling)"]
        CronService["Cron Service (Interval: 10s)"]
        Postgres[("PostgreSQL (Port 5433)")]
    end

    %% Web API Actions
    WebAPI -- "Push Job" --> Redis
    WebAPI -- "Insert Row (PENDING)" --> Postgres

    %% Queue Worker Actions
    Worker -- "Pop Job" --> Redis
    Worker -- "Update Status (ACTIVE/DONE/FAILED)" --> Postgres

    %% Cron Service Actions
    CronService -- "Poll every 10s" --> Postgres
    CronService -- "Process & Update" --> Postgres

    %% Benchmarking Connections
    Benchmarking -- "Query Logs" --> Postgres
```

---

## 📁 Directory Structure

```
.
├── dist/                     # Compiled JavaScript files (build target)
├── node_modules/             # Node.js dependencies
├── src/                      # Source files (TypeScript)
│   ├── benchmark.ts          # Benchmarking engine script
│   ├── cron.ts               # Standalone Cron polling service
│   ├── db.ts                 # Database pool, health check, and DDL migrations
│   ├── index.ts              # Express Web API and BullBoard dashboard
│   ├── queue.ts              # BullMQ queue publisher configuration
│   └── worker.ts             # BullMQ queue consumer (worker daemon)
├── .env                      # Local environment configuration file (git-ignored)
├── .env.example              # Template environment configuration file
├── .gitignore                # Git-ignored folders and files
├── Dockerfile                # Production Docker image configuration
├── README.md                 # Complete system guide (this file)
├── docker-compose.yml        # Multi-service orchestration configuration
├── package-lock.json         # Lockfile for dependency tree
├── package.json              # Dependency manifests & run scripts
├── submission.json           # Evaluation configuration metadata
└── tsconfig.json             # TypeScript compiler rules
```

---

## 🧠 Architectural Concepts (By Developer Level)

### 🟢 Junior Level: The Basics
* **What is a Background Job?** In web servers, certain tasks (like generating reports or sending large amounts of email) take a long time. If the server processes them during the HTTP request, the user has to wait. Instead, we save the request details to a database or queue and return an immediate response. The job is then processed "in the background" by separate worker scripts.
* **Database vs. Queue:** 
  * The **Cron Service** queries the database at intervals looking for work.
  * The **Queue Service** uses Redis to send tasks directly to workers the moment they are created.
* **Job State Machine:** Every background job transitions through a lifecycle:
  ```
  [PENDING]  -->  [ACTIVE]  -->  [DONE]
                     |
                     +--------->  [FAILED]
  ```

---

### 🟡 Mid-Level: The Architecture
* **Discovery Latency:** If a Cron job polls every 10 seconds, and you submit a job 1 second after the Cron finishes, that job waits 9 seconds just to be discovered. The Queue pathway has near-zero discovery latency ($< 100\text{ms}$) because Redis pushes tasks immediately.
* **Concurrency vs. Sequential:** The Cron service processes jobs one-by-one (sequentially) to keep queries simple. The Queue workers process up to 3 jobs at once (concurrently) to maximize CPU utilization.
* **Backoff Retries:** If a worker crashes or encounters an error (e.g. database overload), it shouldn't retry immediately (which could crash the database again). It waits for a delay that doubles on each retry (e.g. 5s, then 10s, then 20s) to let the database recover.
* **Exponential Backoff Formula:**
  $$\text{Delay}_n = \text{Initial Delay} \times 2^{(n-1)}$$
  Where $n$ is the retry attempt. For an initial delay of $5\text{s}$:
  * Retry 1 ($n=1$): $5 \times 2^0 = 5\text{s}$
  * Retry 2 ($n=2$): $5 \times 2^1 = 10\text{s}$
  * Retry 3 ($n=3$): $5 \times 2^2 = 20\text{s}$

---

### 🔴 Senior Level: Distributed Systems Core
* **PostgreSQL Advisory Locks:** To prevent multiple Cron worker containers from fetching and double-processing the same database row, we use PostgreSQL's application-defined locks. We convert the job's 128-bit UUID to a unique 64-bit bigint in SQL using MD5 hashing, and request a session-level lock:
  ```sql
  SELECT pg_try_advisory_lock(('x' || substr(md5(id::text), 1, 16))::bit(64)::bigint)
  ```
  If another container holds the lock, the function immediately returns `false` and the worker skips it, achieving distributed synchronization without table locking overhead.
* **Session vs. Transaction Locks:** Transaction locks (`pg_try_advisory_xact_lock`) automatically release when a transaction closes. Since our simulated work spans several seconds and involves multiple sequential queries, we use session locks (`pg_try_advisory_lock`), which we explicitly release using `pg_advisory_unlock` once processing is complete or encounters an error.
* **Tail Latency (p95):** Average latency can hide performance spikes (e.g., if 95 jobs start in 10ms, but 5 jobs take 10 seconds, the average looks decent). The 95th percentile (p95) indicates the maximum latency experienced by 95% of users, giving a clear picture of tail-end bottlenecks.
* **Throughput:** Calculated as:
  $$\text{Throughput (jobs/min)} = \frac{\text{Total Jobs Completed}}{\text{Duration in Minutes}}$$
  Where $\text{Duration} = \max(T_{\text{completed}}) - \min(T_{\text{submitted}})$ (representing the difference between the last completed job and first submitted job in the batch).

---

## 🛠️ Code Implementation Highlights

### Database DDL Schema (`src/db.ts`)
```sql
CREATE TABLE IF NOT EXISTS jobs (
  id UUID PRIMARY KEY,
  type VARCHAR(50) NOT NULL CHECK (type IN ('CRON', 'QUEUE')),
  priority INT DEFAULT 10,
  status VARCHAR(50) NOT NULL CHECK (status IN ('PENDING', 'ACTIVE', 'DONE', 'FAILED')),
  submitted_at BIGINT NOT NULL,
  started_at BIGINT,
  completed_at BIGINT,
  worker_id VARCHAR(255),
  attempts INT DEFAULT 0
);

CREATE TABLE IF NOT EXISTS execution_logs (
  job_id UUID NOT NULL,
  worker_id VARCHAR(255) NOT NULL,
  processed_at BIGINT NOT NULL,
  PRIMARY KEY (job_id, worker_id)
);
```

### Advisory Lock Query (`src/cron.ts`)
```typescript
const lockRes = await client.query(
  `SELECT pg_try_advisory_lock(('x' || substr(md5($1::text), 1, 16))::bit(64)::bigint) as locked`,
  [jobId]
);
const hasLock = lockRes.rows[0].locked;
```

### Queue Publisher Configuration (`src/queue.ts`)
```typescript
await exportQueue.add(
  'export-job',
  { jobId, userId },
  {
    jobId: jobId,
    priority: priority,
    attempts: 4, // 1 initial + 3 retries
    backoff: {
      type: 'exponential',
      delay: 5000, // 5s, 10s, 20s
    },
  }
);
```

---

## ⚙️ Environment Configuration

The application is configured using a `.env` file at the root. You can copy the template provided:

```bash
cp .env.example .env
```

| Key | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql://postgres:password@localhost:5433/job_lab` | PostgreSQL database connection string (host port 5433). |
| `REDIS_URL` | `redis://localhost:6379` | Redis server connection string. |
| `CRON_INTERVAL_MS` | `10000` | Polling frequency of the Cron Service in milliseconds. |
| `PORT` | `3000` | Express Web API port (host port 3000 to prevent conflicts). |

---

## 🚀 Spin Up Environment (Single Command)

Ensure you have **Docker** and **Docker Compose** running, then execute:

```bash
docker-compose up --build -d
```

This starts all five services in the background:
1. `job_lab_postgres` (Database)
2. `job_lab_redis` (Broker)
3. `job_lab_api` (Web API Server)
4. `job_lab_cron_worker` (Cron Poller)
5. `job_lab_queue_worker` (Queue Worker)

To verify all containers are running and healthy, run:
```bash
docker-compose ps
```

---

## 🧪 Testing & Verification Guide

### 1. Web API Validation
Submit a background job request to the Express API to verify database insertions and response schemas.

**Command:**
```bash
curl -X POST -H "Content-Type: application/json" \
  -d '{"type":"QUEUE","priority":5,"user_id":"user_test_123"}' \
  http://localhost:3000/api/export
```

**Expected JSON Response (201 Created):**
```json
{
  "job_id": "37183a48-d9b8-45cb-88bb-25e2f9be43e9",
  "status": "PENDING",
  "type": "QUEUE"
}
```

---

### 2. Cron Pathway Verification
Verify that the Cron Service polls, processes sequentially, and respects the configured interval.

1. **Insert Jobs:** Submit 3 CRON jobs via the API:
   ```bash
   for i in {1..3}; do
     curl -X POST -H "Content-Type: application/json" \
       -d "{\"type\":\"CRON\",\"priority\":10,\"user_id\":\"user_cron_$i\"}" \
       http://localhost:3000/api/export
     echo ""
   done
   ```
2. **Inspect Logs:** View the logs of the cron service:
   ```bash
   docker logs job_lab_cron_worker
   ```
3. **Expected Behavior:** You will see the service acquire locks and process the jobs one by one. The logs will prove they execute sequentially, with each job taking a random 2-10 seconds to generate.

---

### 3. PostgreSQL Advisory Lock Verification (Double-Processing Check)
Verify that when multiple Cron services are running, they do not double-process jobs.

1. Scale the Cron worker service to 2 instances:
   ```bash
   docker-compose up -d --scale cron-worker=2
   ```
2. Submit 10 CRON jobs:
   ```bash
   for i in {1..10}; do
     curl -X POST -H "Content-Type: application/json" \
       -d "{\"type\":\"CRON\",\"priority\":10,\"user_id\":\"user_lock_test_$i\"}" \
       http://localhost:3000/api/export
     echo ""
   done
   ```
3. Wait 30 seconds for processing to finish, then query the execution logs in the database.
4. **Validation:** Check the `execution_logs` table (either via DB client or log files). No `job_id` will have more than one entry, proving that the advisory locking mechanism successfully coordinated the two instances.

---

### 4. Queue Pathway Verification (Priority, Concurrency & Retries)
Verify the Queue Workers handle concurrency, priorities, and exponential backoffs.

1. **Failure & Concurrency:** Queue jobs have a 20% simulated crash rate. When a job fails, the worker logs `Job failed. Scheduling retry...` and changes its status in the DB back to `PENDING`.
2. **Exponential Backoff:** The worker retries the job, waiting `5s` for the 1st retry, `10s` for the 2nd, and `20s` for the 3rd.
3. **Logs Inspection:**
   ```bash
   docker logs job_lab_queue_worker
   ```
   Look for:
   * 3 jobs running concurrently.
   * Priority jobs (priority 1) running before priority 10 jobs.
   * Jobs throwing simulated errors and waiting the correct exponential backoff duration before re-processing.

---

### 5. Observability Dashboard
Monitor active, completed, failed, and delayed queue jobs in real-time.

* Open your browser and navigate to: `http://localhost:3000/admin/queues`
* This displays the **Bull-Board UI**, showing queue throughput, job data payloads, and failed stack traces.

---

## 📊 Running the Benchmarking Engine

To run a full performance benchmark comparing both pathways, make sure you have the services running and run:

```bash
npm run benchmark
```

### What it does:
1. Submits **100 CRON jobs** concurrently to the API and waits for them to complete.
2. Submits **100 QUEUE jobs** concurrently to the API and waits for them to complete.
3. Calculates **average latency**, **p95 latency**, and **completed throughput** (jobs/min) for both.
4. Generates a statistics report saved to `output/benchmarking.json`.

### Output JSON Format (`output/benchmarking.json`):
```json
{
  "cron_stats": {
    "avg_latency_ms": 7615.00,
    "p95_latency_ms": 10212.00,
    "total_throughput_jobs_per_min": 7.14
  },
  "queue_stats": {
    "avg_latency_ms": 2537.50,
    "p95_latency_ms": 5051.00,
    "total_throughput_jobs_per_min": 14.21
  }
}
```

---

## 🛠️ Troubleshooting & FAQ

### Port Conflicts
* **Error:** `Bind for 0.0.0.0:5432 failed: port is already allocated`
  * **Solution:** A local instance of PostgreSQL is running on your host machine. We have configured Docker Compose to expose Postgres on port `5433` (`5433:5432`) to avoid conflicts. Make sure your local connection uses port `5433`.
* **Error:** `Bind for 0.0.0.0:3000 failed: port is already allocated`
  * **Solution:** A local application is running on port 3000. We have configured the API to bind to port `3000` (`3000:3000`) and configured `submission.json` accordingly.

### Redis Connection Timeouts
* **Error:** `MaxRetriesPerRequest: null` warnings
  * **Solution:** BullMQ workers require setting `maxRetriesPerRequest: null` on the ioredis instance to prevent connection drops from interfering with job locks. This is pre-configured in `src/queue.ts` and `src/worker.ts`.

---

## 🛑 Spin Down
To stop all services and free up port allocations on your host:

```bash
docker-compose down
```
