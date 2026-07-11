import express from 'express';
import dotenv from 'dotenv';
import { checkConnection, runMigrations } from './db.js';

dotenv.config();

const app = express();
const port = process.env.PORT || 3000;

app.get('/health', (req, res) => {
  res.status(200).json({ status: 'healthy' });
});

async function startServer() {
  try {
    // Run DB migrations on startup
    await checkConnection();
    await runMigrations();
    
    app.listen(port, () => {
      console.log(`Server listening on port ${port}`);
    });
  } catch (error) {
    console.error("Failed to start server due to DB connection error:", error);
    process.exit(1);
  }
}

startServer();
