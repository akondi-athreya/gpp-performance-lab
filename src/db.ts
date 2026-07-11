import pg from 'pg';
import dotenv from 'dotenv';

dotenv.config();

const { Pool } = pg;

const connectionString = process.env.DATABASE_URL;

if (!connectionString) {
  console.error("DATABASE_URL environment variable is not defined!");
  process.exit(1);
}

export const pool = new Pool({
  connectionString,
});

export async function checkConnection(): Promise<void> {
  const client = await pool.connect();
  try {
    const res = await client.query('SELECT NOW()');
    console.log(`Database connected successfully. Server time: ${res.rows[0].now}`);
  } finally {
    client.release();
  }
}

export async function runMigrations(): Promise<void> {
  const client = await pool.connect();
  try {
    console.log("Running database migrations...");
    
    // Create jobs table
    await client.query(`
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
    `);

    // Create execution_logs table
    await client.query(`
      CREATE TABLE IF NOT EXISTS execution_logs (
        job_id UUID NOT NULL,
        worker_id VARCHAR(255) NOT NULL,
        processed_at BIGINT NOT NULL,
        PRIMARY KEY (job_id, worker_id)
      );
    `);

    console.log("Database migrations completed successfully.");
  } catch (error) {
    console.error("Database migration failed:", error);
    throw error;
  } finally {
    client.release();
  }
}
