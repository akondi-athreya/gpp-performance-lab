import { Worker } from 'bullmq';
import IORedis from 'ioredis';
import { v4 as uuidv4 } from 'uuid';
import dotenv from 'dotenv';
import { pool } from './db.js';

dotenv.config();

const redisUrl = process.env.REDIS_URL || 'redis://localhost:6379';
const workerId = process.env.HOSTNAME || `queue-worker-${uuidv4().substring(0, 8)}`;

console.log(`[${workerId}] Queue Worker started. Concurrency: 3`);

const connection = new IORedis(redisUrl, {
  maxRetriesPerRequest: null,
});

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

const worker = new Worker(
  'export-queue',
  async (job) => {
    const { jobId, userId } = job.data;
    const currentAttempt = job.attemptsMade + 1;
    const startedAt = Date.now();

    console.log(`[${workerId}] Processing job ${jobId} (Attempt ${currentAttempt}/4)...`);

    // 1. Update database to ACTIVE
    await pool.query(
      `UPDATE jobs 
       SET status = $1, started_at = $2, worker_id = $3, attempts = $4 
       WHERE id = $5`,
      ['ACTIVE', startedAt, workerId, currentAttempt, jobId]
    );

    // 2. 20% Failure Simulation
    if (Math.random() < 0.2) {
      console.warn(`[${workerId}] Job ${jobId} failed due to simulated error.`);
      throw new Error(`Simulated worker crash`);
    }

    // 3. Simulate work (2-10 seconds sleep)
    const workDuration = Math.floor(Math.random() * 8001) + 2000;
    await sleep(workDuration);

    // 4. Update database to DONE
    const completedAt = Date.now();
    await pool.query(
      `UPDATE jobs SET status = $1, completed_at = $2 WHERE id = $3`,
      ['DONE', completedAt, jobId]
    );

    console.log(`[${workerId}] Completed job ${jobId} (took ${workDuration}ms)`);
  },
  {
    connection,
    concurrency: 3,
  }
);

// Worker Failed event (triggered when a job fails an attempt)
worker.on('failed', async (job, err) => {
  if (!job) return;
  const { jobId } = job.data;
  const maxAttempts = job.opts.attempts || 1;
  const failedAttempts = job.attemptsMade;

  if (failedAttempts >= maxAttempts) {
    console.error(`[${workerId}] Job ${jobId} failed after exhausting all ${maxAttempts} attempts. Setting status to FAILED.`);
    await pool.query(
      `UPDATE jobs SET status = $1, completed_at = $2 WHERE id = $3`,
      ['FAILED', Date.now(), jobId]
    );
  } else {
    console.log(`[${workerId}] Job ${jobId} failed (Attempt ${failedAttempts}/${maxAttempts}). Scheduling retry...`);
    await pool.query(
      `UPDATE jobs SET status = $1 WHERE id = $2`,
      ['PENDING', jobId]
    );
  }
});

worker.on('error', (failedReason) => {
  console.error("Worker error:", failedReason);
});
