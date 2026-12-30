import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { pool, closeDb } from '../config/db.js';

const MIGRATION_LOCK_ID = 738291;
const MIGRATIONS_DIR = fileURLToPath(new URL('../../migrations', import.meta.url));

export async function runMigrations(): Promise<void> {
  const client = await pool.connect();
  let lockAcquired = false;
  let destroyClient = false;

  try {
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_ID]);
    lockAcquired = true;

    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        filename TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    const { rows } = await client.query<{ filename: string }>(
      'SELECT filename FROM schema_migrations'
    );
    const applied = new Set(rows.map((r) => r.filename));

    const files = (await readdir(MIGRATIONS_DIR))
      .filter((f) => f.endsWith('.sql'))
      .sort();

    let appliedCount = 0;

    for (const file of files) {
      if (applied.has(file)) continue;

      const sql = await readFile(path.join(MIGRATIONS_DIR, file), 'utf-8');

      try {
        await client.query('BEGIN');
        await client.query(sql);
        await client.query(
          'INSERT INTO schema_migrations (filename) VALUES ($1)',
          [file]
        );
        await client.query('COMMIT');
        appliedCount++;
        console.log(`[Migrate] Applied ${file}`);
      } catch (err) {
        try {
          await client.query('ROLLBACK');
        } catch {
          destroyClient = true;
        }
        throw err;
      }
    }

    if (appliedCount === 0) {
      console.log('[Migrate] Schema is already up to date');
    }
  } finally {
    if (lockAcquired && !destroyClient) {
      try {
        await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_ID]);
      } catch {
        destroyClient = true;
      }
    }
    client.release(destroyClient);
  }
}

const isMain =
  process.argv[1] !== undefined &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);

if (isMain) {
  runMigrations()
    .catch((err) => {
      console.error('[Migrate] Migration failed:', err);
      process.exitCode = 1;
    })
    .finally(() => closeDb());
}
