import 'dotenv/config';
import { setTimeout as sleep } from 'node:timers/promises';
import { pool, closeDb } from '../config/db.js';
import { logger } from '../config/logger.js';
import { initRabbitMQ, closeRabbitMQ } from '../config/rabbitmq.js';

let isShuttingDown = false;

async function bootstrap(): Promise<void> {
  try {
    await pool.query('SELECT 1');
    logger.info('Postgres connected');

    await initRabbitMQ();
    logger.info('RabbitMQ connected');

    while (!isShuttingDown) {
        await sleep(1000)
    };

  } catch (err) {
    logger.error({ err }, 'Failed to start fanout');
    process.exitCode = 1;
    } finally {
        await Promise.allSettled([closeRabbitMQ(), closeDb()]);
        logger.info('Shutdown complete');
    };
};

async function shutdown(): Promise<void>{
   if (isShuttingDown) return; 
  logger.info('Shutdown requested...');
  isShuttingDown = true;
}

// Graceful shutdown on termination signals
process.on('SIGTERM', () => {
  logger.info('SIGTERM received');
  void shutdown();
});

process.on('SIGINT', () => {
  logger.info('SIGINT received');
  void shutdown();
});


bootstrap();
