import express from 'express';
import dotenv from 'dotenv';
import { v4 as uuidv4 } from 'uuid';
import { createBullBoard } from '@bull-board/api';
import { BullMQAdapter } from '@bull-board/api/bullMQAdapter';
import { ExpressAdapter } from '@bull-board/express';

import { pool, checkConnection, runMigrations } from './db.js';
import { addJobToQueue, exportQueue } from './queue.js';

dotenv.config();

const app = express();
const port = process.env.PORT || 3001;

app.use(express.json());

// Set up BullBoard Dashboard
const serverAdapter = new ExpressAdapter();
serverAdapter.setBasePath('/admin/queues');

createBullBoard({
  queues: [new BullMQAdapter(exportQueue)],
  serverAdapter: serverAdapter,
});

app.use('/admin/queues', serverAdapter.getRouter());

// Health Check Endpoint
app.get('/health', (req, res) => {
  res.status(200).json({ status: 'healthy' });
});

// Job Submission Endpoint
app.post('/api/export', async (req, res) => {
  try {
    const { type, priority: rawPriority, user_id } = req.body;

    // 1. Validation
    if (!type || (type !== 'CRON' && type !== 'QUEUE')) {
      res.status(400).json({ error: "Invalid or missing 'type'. Must be 'CRON' or 'QUEUE'." });
      return;
    }

    if (!user_id || typeof user_id !== 'string' || user_id.trim() === '') {
      res.status(400).json({ error: "Invalid or missing 'user_id'. Must be a non-empty string." });
      return;
    }

    let priority = 10;
    if (rawPriority !== undefined) {
      const parsedPriority = Number(rawPriority);
      if (isNaN(parsedPriority) || parsedPriority < 1 || parsedPriority > 10 || !Number.isInteger(parsedPriority)) {
        res.status(400).json({ error: "Invalid 'priority'. Must be an integer between 1 and 10." });
        return;
      }
      priority = parsedPriority;
    }

    // 2. Database Insertion
    const jobId = uuidv4();
    const submittedAt = Date.now();

    await pool.query(
      `INSERT INTO jobs (id, type, priority, status, submitted_at, attempts)
       VALUES ($1, $2, $3, $4, $5, $6)`,
      [jobId, type, priority, 'PENDING', submittedAt, 0]
    );

    // 3. Pathway Dispatch
    if (type === 'QUEUE') {
      await addJobToQueue(jobId, priority, user_id);
    }

    // 4. Response
    res.status(201).json({
      job_id: jobId,
      status: 'PENDING',
      type: type
    });
  } catch (error) {
    console.error("Error creating export job:", error);
    res.status(500).json({ error: "Internal server error" });
  }
});

async function startServer() {
  try {
    // Run DB migrations on startup
    await checkConnection();
    await runMigrations();
    
    app.listen(port, () => {
      console.log(`Server listening on port ${port}`);
      console.log(`BullMQ dashboard available at http://localhost:${port}/admin/queues`);
    });
  } catch (error) {
    console.error("Failed to start server due to startup error:", error);
    process.exit(1);
  }
}

startServer();
