import 'dotenv/config';
import type { Server } from 'node:http';
import { app } from '../app.js';
import { pool, closeDb } from '../config/db.js';
import { logger } from '../config/logger.js';
import { redis } from '../config/redis.js';
import { initRabbitMQ, closeRabbitMQ } from '../config/rabbitmq.js';

const PORT = Number(process.env.PORT) || 3000;

let server: Server | null = null;
let isShuttingDown = false;

async function shutdown(signal: string): Promise<void> {
  if (isShuttingDown) return;
  isShuttingDown = true;

  logger.info({ signal }, 'Shutting down API');

  try {
    if (server) {
      await new Promise<void>((resolve, reject) => {
        server!.close((err) => (err ? reject(err) : resolve()));
      });
    }

    await closeRabbitMQ();
    await Promise.all([closeDb(), redis.quit()]);

    logger.info('API shutdown complete');
    process.exit(0);
  } catch (err) {
    logger.error({ err }, 'Error during API shutdown');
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

    server = app.listen(PORT, () => {
      logger.info({ port: PORT }, 'API server listening');
    });
  } catch (err) {
    logger.error({ err }, 'Failed to start API');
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
