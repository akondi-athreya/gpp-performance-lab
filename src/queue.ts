import { Queue } from 'bullmq';
import IORedis from 'ioredis';
import dotenv from 'dotenv';

dotenv.config();

const redisUrl = process.env.REDIS_URL || 'redis://localhost:6379';

// MaxRetriesPerRequest must be null for BullMQ compatibility
const connection = new IORedis(redisUrl, {
  maxRetriesPerRequest: null,
});

export const exportQueue = new Queue('export-queue', {
  connection,
  defaultJobOptions: {
    removeOnComplete: true,
    removeOnFail: false,
  }
});

export async function addJobToQueue(jobId: string, priority: number, userId: string): Promise<void> {
  console.log(`[Queue] Adding job ${jobId} to Redis queue with priority ${priority}`);
  
  await exportQueue.add(
    'export-job',
    { jobId, userId },
    {
      jobId: jobId, // Explicitly set jobId so we can query/track it
      priority: priority, // BullMQ: lower value = higher priority (1 is picked up before 10)
      attempts: 4, // 1 initial + 3 retries
      backoff: {
        type: 'exponential',
        delay: 5000, // Exponential backoff: 5s, 10s, 20s
      },
    }
  );
}
