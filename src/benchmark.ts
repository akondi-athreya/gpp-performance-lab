import { pool } from './db.js';
import fs from 'fs/promises';
import path from 'path';
import dotenv from 'dotenv';

dotenv.config();

const apiUrl = process.env.API_URL || 'http://localhost:3000';
const numJobs = 100;

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

interface JobRow {
  id: string;
  status: string;
  submitted_at: string;
  started_at: string | null;
  completed_at: string | null;
}

async function submitJob(type: 'CRON' | 'QUEUE', index: number): Promise<string> {
  const res = await fetch(`${apiUrl}/api/export`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      type,
      priority: Math.floor(Math.random() * 10) + 1, // Random priority 1-10 to stress sorting
      user_id: `bench_user_${type.toLowerCase()}_${index}`,
    }),
  });

  if (!res.ok) {
    throw new Error(`Failed to submit job: ${res.statusText}`);
  }

  const data = (await res.json()) as { job_id: string };
  return data.job_id;
}

async function waitForJobsCompletion(jobIds: string[]): Promise<JobRow[]> {
  console.log(`Waiting for ${jobIds.length} jobs to complete...`);
  while (true) {
    const res = await pool.query(
      `SELECT id, status, submitted_at, started_at, completed_at FROM jobs WHERE id = ANY($1)`,
      [jobIds]
    );
    const rows = res.rows as JobRow[];

    const completed = rows.filter(r => r.status === 'DONE' || r.status === 'FAILED');
    console.log(`Progress: ${completed.length}/${jobIds.length} completed.`);

    if (completed.length === jobIds.length) {
      return rows;
    }
    await sleep(2000);
  }
}

function calculateStats(jobs: JobRow[]) {
  const latencies = jobs
    .map(j => {
      if (!j.started_at) return null;
      return Number(j.started_at) - Number(j.submitted_at);
    })
    .filter((l): l is number => l !== null)
    .sort((a, b) => a - b);

  if (latencies.length === 0) {
    return { avg_latency_ms: 0, p95_latency_ms: 0, total_throughput_jobs_per_min: 0 };
  }

  const sum = latencies.reduce((a, b) => a + b, 0);
  const avg_latency_ms = sum / latencies.length;

  const p95Index = Math.floor(latencies.length * 0.95);
  const p95_latency_ms = latencies[p95Index];

  // Throughput calculation: total jobs divided by duration in minutes
  const submittedAtTimes = jobs.map(j => Number(j.submitted_at));
  const completedAtTimes = jobs.map(j => Number(j.completed_at || j.started_at || Date.now()));
  
  const minSubmit = Math.min(...submittedAtTimes);
  const maxComplete = Math.max(...completedAtTimes);
  const durationMs = maxComplete - minSubmit;
  const durationMin = durationMs / 60000;

  const total_throughput_jobs_per_min = jobs.length / (durationMin || 1);

  return {
    avg_latency_ms: parseFloat(avg_latency_ms.toFixed(2)),
    p95_latency_ms: parseFloat(p95_latency_ms.toFixed(2)),
    total_throughput_jobs_per_min: parseFloat(total_throughput_jobs_per_min.toFixed(2)),
  };
}

async function runBenchmark() {
  console.log("Starting Benchmark Execution...");
  console.log(`API URL: ${apiUrl}`);

  // --- 1. CRON PATHWAY ---
  console.log("\n--- Step 1: Submitting 100 jobs to CRON Pathway ---");
  const cronJobIds: string[] = [];
  for (let i = 0; i < numJobs; i++) {
    const jobId = await submitJob('CRON', i);
    cronJobIds.push(jobId);
  }
  console.log("Successfully submitted 100 CRON jobs. Monitoring completion...");
  const cronJobsData = await waitForJobsCompletion(cronJobIds);
  const cron_stats = calculateStats(cronJobsData);
  console.log("CRON Stats:", cron_stats);

  // --- 2. QUEUE PATHWAY ---
  console.log("\n--- Step 2: Submitting 100 jobs to QUEUE Pathway ---");
  const queueJobIds: string[] = [];
  for (let i = 0; i < numJobs; i++) {
    const jobId = await submitJob('QUEUE', i);
    queueJobIds.push(jobId);
  }
  console.log("Successfully submitted 100 QUEUE jobs. Monitoring completion...");
  const queueJobsData = await waitForJobsCompletion(queueJobIds);
  const queue_stats = calculateStats(queueJobsData);
  console.log("QUEUE Stats:", queue_stats);

  // --- 3. WRITE OUTPUT ---
  const results = {
    cron_stats,
    queue_stats,
  };

  const outputDir = path.join(process.cwd(), 'output');
  await fs.mkdir(outputDir, { recursive: true });
  const outputPath = path.join(outputDir, 'benchmarking.json');
  await fs.writeFile(outputPath, JSON.stringify(results, null, 2), 'utf-8');

  console.log(`\nBenchmark completed. Results written to ${outputPath}`);
}

runBenchmark()
  .then(() => {
    process.exit(0);
  })
  .catch(err => {
    console.error("Benchmark failed:", err);
    process.exit(1);
  });
