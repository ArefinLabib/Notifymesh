import 'dotenv/config';
import { pool, closeDb } from '../config/db.js';
import { logger } from '../config/logger.js';
import { redis } from '../config/redis.js';
import { initRabbitMQ, closeRabbitMQ } from '../config/rabbitmq.js';
import { startDispatchWorker } from '../workers/dispatchWorker.js';

let isShuttingDown = false;

async function shutdown(signal: string): Promise<void> {
  if (isShuttingDown) return;
  isShuttingDown = true;

  logger.info({ signal }, 'Shutting down async worker');

  try {
    await closeRabbitMQ();
    await Promise.all([closeDb(), redis.quit()]);

    logger.info('worker shutdown complete');
    process.exit(0);
  } catch (err) {
    logger.error({ err }, 'Error during worker shutdown');
    process.exit(1);
  }
}

async function bootstrap(): Promise<void> {
  try {
    await pool.query('SELECT 1');
    logger.info('Postgres connected');

    await redis.ping();
    logger.info('Redis connected');

    await initRabbitMQ();
    logger.info('RabbitMQ connected');

    await startDispatchWorker();
  } catch (err) {
    logger.error({ err }, 'Failed to start worker');
    await Promise.allSettled([closeRabbitMQ(), closeDb(), redis.quit()]);
    process.exit(1);
  }
}

process.on('SIGTERM', () => {
  void shutdown('SIGTERM');
});
process.on('SIGINT', () => {
  void shutdown('SIGINT');
});

void bootstrap();
