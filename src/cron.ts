import dotenv from 'dotenv';
import { v4 as uuidv4 } from 'uuid';
import { pool } from './db.js';

dotenv.config();

const intervalMs = Number(process.env.CRON_INTERVAL_MS) || 10000;
const enableAdvisoryLocks = process.env.ENABLE_ADVISORY_LOCKS !== 'false';
const workerId = process.env.HOSTNAME || `cron-worker-${uuidv4().substring(0, 8)}`;

console.log(`[${workerId}] Cron Service started. Interval: ${intervalMs}ms, Advisory Locking: ${enableAdvisoryLocks}`);

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

async function processJob(client: any, jobId: string) {
  const startedAt = Date.now();
  console.log(`[${workerId}] Starting job ${jobId}...`);

  // Update to ACTIVE
  await client.query(
    `UPDATE jobs SET status = $1, started_at = $2, worker_id = $3 WHERE id = $4`,
    ['ACTIVE', startedAt, workerId, jobId]
  );

  // Insert into execution_logs
  await client.query(
    `INSERT INTO execution_logs (job_id, worker_id, processed_at) VALUES ($1, $2, $3)`,
    [jobId, workerId, startedAt]
  );

  // Simulate work (2-10 seconds)
  const workDuration = Math.floor(Math.random() * 8001) + 2000;
  await sleep(workDuration);

  // Update to DONE
  const completedAt = Date.now();
  await client.query(
    `UPDATE jobs SET status = $1, completed_at = $2 WHERE id = $3`,
    ['DONE', completedAt, jobId]
  );

  console.log(`[${workerId}] Completed job ${jobId} (took ${workDuration}ms)`);
}

async function pollAndProcess() {
  const client = await pool.connect();
  try {
    // 1. Fetch pending CRON jobs
    const res = await client.query(
      `SELECT id FROM jobs WHERE type = 'CRON' AND status = 'PENDING' ORDER BY submitted_at ASC`
    );
    const jobs = res.rows;

    if (jobs.length > 0) {
      console.log(`[${workerId}] Found ${jobs.length} pending CRON jobs.`);
    }

    for (const job of jobs) {
      let hasLock = false;
      
      if (enableAdvisoryLocks) {
        // Hashing UUID to a 64-bit bigint in SQL for advisory lock
        const lockRes = await client.query(
          `SELECT pg_try_advisory_lock(('x' || substr(md5($1::text), 1, 16))::bit(64)::bigint) as locked`,
          [job.id]
        );
        hasLock = lockRes.rows[0].locked;
        
        if (!hasLock) {
          console.log(`[${workerId}] Job ${job.id} is locked by another instance. Skipping.`);
          continue;
        }
        console.log(`[${workerId}] Acquired advisory lock for job ${job.id}`);
      }

      try {
        await processJob(client, job.id);
      } catch (err) {
        console.error(`[${workerId}] Error processing job ${job.id}:`, err);
        // Reset status to FAILED in case of crash during run
        await client.query(
          `UPDATE jobs SET status = $1, completed_at = $2 WHERE id = $3`,
          ['FAILED', Date.now(), job.id]
        );
      } finally {
        if (enableAdvisoryLocks && hasLock) {
          await client.query(
            `SELECT pg_advisory_unlock(('x' || substr(md5($1::text), 1, 16))::bit(64)::bigint)`,
            [job.id]
          );
          console.log(`[${workerId}] Released advisory lock for job ${job.id}`);
        }
      }
    }
  } catch (err) {
    console.error(`[${workerId}] Error during polling:`, err);
  } finally {
    client.release();
  }
}

async function main() {
  while (true) {
    await pollAndProcess();
    await sleep(intervalMs);
  }
}

main().catch(err => {
  console.error("Fatal error in Cron Service:", err);
  process.exit(1);
});
