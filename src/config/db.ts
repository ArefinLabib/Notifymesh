import 'dotenv/config';
import { Pool, type PoolClient } from 'pg';

export const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  max: 20,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 5000,
});

pool.on('error', (err) => {
  console.error('[Postgres] Unexpected error on idle client:', err);
});

export async function withTransaction<T>(
  fn: (client: PoolClient) => Promise<T>
): Promise<T> {
  const client = await pool.connect();
  let destroyClient = false;

  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch (rollbackErr) {
      destroyClient = true;
      console.error('[Postgres] ROLLBACK failed:', rollbackErr);
    }
    throw err;
  } finally {
    client.release(destroyClient);
  }
}

export async function closeDb(): Promise<void> {
  await pool.end();
}

export default pool;
