import pg from 'pg';
import { migrate } from './migrations.js';
import { Listener } from './listener.js';
import { Worker } from './worker.js';
import type { AddOptions, DeadJob, Handler, JobState, Queryable, WorkOptions } from './types.js';

export interface TurneroOptions {
  /** Pool to use. Turnero never closes a pool it did not create. */
  pool?: pg.Pool;
  /** Used to create a pool when `pool` is not given. */
  connectionString?: string;
  /** Postgres schema for Turnero's tables. Default "turnero". */
  schema?: string;
  /**
   * Wake idle workers with LISTEN/NOTIFY as soon as a job is added. Uses one extra connection
   * per process with workers. Turn it off behind a transaction pooler such as PgBouncer, where
   * LISTEN does not work. Default true.
   */
  notify?: boolean;
}

const IDENTIFIER = /^[a-z_][a-z0-9_]{0,62}$/;

/** NOTIFY payloads are limited to 8000 bytes. Longer names just wait for the poll. */
const MAX_NOTIFIED_QUEUE = 1_000;

const UNIQUE_VIOLATION = '23505';

export class Turnero {
  readonly pool: pg.Pool;
  /** Quoted schema name, safe to interpolate in SQL. */
  readonly schema: string;
  private readonly ownsPool: boolean;
  private readonly listener?: Listener;
  private readonly workers = new Set<Worker>();

  constructor(options: TurneroOptions = {}) {
    const schema = options.schema ?? 'turnero';
    if (!IDENTIFIER.test(schema)) {
      throw new Error(`Invalid schema name "${schema}": use lowercase letters, digits and _`);
    }
    this.schema = `"${schema}"`;
    this.ownsPool = !options.pool;
    this.pool = options.pool ?? new pg.Pool({ connectionString: options.connectionString });
    if (options.notify ?? true) {
      this.listener = new Listener(this.pool.options, this.schema, (queue) => {
        for (const worker of this.workers) if (!queue || worker.queue === queue) worker.wakeUp();
      });
    }
  }

  /** Creates or updates Turnero's tables. Safe to call on every boot. */
  async migrate(): Promise<void> {
    const client = await this.pool.connect();
    try {
      await migrate(client, this.schema);
    } finally {
      client.release();
    }
  }

  /**
   * Adds a job and returns its id. Pass `{ db: client }` with the client of an open
   * transaction to enqueue atomically with your own writes: if the transaction rolls
   * back, the job never existed.
   *
   * With `key`, if a pending or running job of the queue already has it, nothing is added
   * and the id of that job is returned.
   */
  async add<T>(queue: string, data: T, options: AddOptions = {}): Promise<string> {
    const db: Queryable = options.db ?? this.pool;
    const runAt = options.runAt ?? (options.delayMs ? new Date(Date.now() + options.delayMs) : null);
    const { rows } = await db.query<{ id: string }>(
      `WITH job AS (
       INSERT INTO ${this.schema}.jobs (queue, data, priority, run_at, max_attempts, key)
       VALUES ($1, $2, $3, coalesce($4, now()), $5, $6)
       -- A no-op update instead of DO NOTHING, which would not return the existing row.
       ON CONFLICT (queue, key) WHERE key IS NOT NULL AND state IN ('pending', 'running')
       DO UPDATE SET key = excluded.key
       RETURNING id, run_at)
       -- Postgres delivers the notice on commit, so workers never look too early.
       SELECT id, CASE WHEN $7 AND run_at <= now() THEN pg_notify($8, $1) END FROM job`,
      [queue, JSON.stringify(data ?? null), options.priority ?? 0, runAt, options.maxAttempts ?? 5, options.key ?? null,
        this.listener !== undefined && queue.length <= MAX_NOTIFIED_QUEUE, this.schema.slice(1, -1)],
    );
    return rows[0]!.id;
  }

  /** Starts processing `queue` with `handler`. Call `stop()` on the result to shut down cleanly. */
  work<T>(queue: string, handler: Handler<T>, options: WorkOptions = {}): Worker {
    const worker = new Worker(this, queue, handler as Handler, options);
    this.workers.add(worker);
    worker.once('stopped', () => {
      this.workers.delete(worker);
      // Without workers the connection is useless and would keep the process alive.
      if (this.workers.size === 0) void this.listener?.stop();
    });
    this.listener?.start();
    worker.start();
    return worker;
  }

  /** Number of jobs per state, optionally for one queue. */
  async counts(queue?: string): Promise<Record<JobState, number>> {
    const { rows } = await this.pool.query<{ state: JobState; n: string }>(
      `SELECT state, count(*) AS n FROM ${this.schema}.jobs
       WHERE $1::text IS NULL OR queue = $1
       GROUP BY state`,
      [queue ?? null],
    );
    const counts: Record<JobState, number> = { pending: 0, running: 0, dead: 0 };
    for (const row of rows) counts[row.state] = Number(row.n);
    return counts;
  }

  /** Jobs that ran out of attempts, latest first. */
  async listDead(queue?: string, limit = 100): Promise<DeadJob[]> {
    const { rows } = await this.pool.query<DeadJob>(
      `SELECT id, queue, data, attempts, max_attempts AS "maxAttempts", last_error AS "lastError",
              created_at AS "createdAt", updated_at AS "diedAt"
       FROM ${this.schema}.jobs
       WHERE state = 'dead' AND ($1::text IS NULL OR queue = $1)
       ORDER BY updated_at DESC, id DESC
       LIMIT $2`,
      [queue ?? null, limit],
    );
    return rows;
  }

  /**
   * Puts a dead job back in its queue with its attempts reset. Resolves to false if there is
   * no such dead job, or if its `key` is already taken by a newer job.
   */
  async retry(id: string): Promise<boolean> {
    try {
      const { rowCount } = await this.pool.query(
        `UPDATE ${this.schema}.jobs
         SET state = 'pending', attempts = 0, run_at = now(), updated_at = now()
         WHERE id = $1 AND state = 'dead'`,
        [id],
      );
      return rowCount === 1;
    } catch (error) {
      if ((error as { code?: string }).code === UNIQUE_VIOLATION) return false;
      throw error;
    }
  }

  /** Deletes a job that is not running. Resolves to false if there was nothing to delete. */
  async remove(id: string): Promise<boolean> {
    const { rowCount } = await this.pool.query(
      `DELETE FROM ${this.schema}.jobs WHERE id = $1 AND state <> 'running'`,
      [id],
    );
    return rowCount === 1;
  }

  /** Deletes dead jobs, optionally only of one queue or that died before a date. Returns how many. */
  async purgeDead(options: { queue?: string; olderThan?: Date } = {}): Promise<number> {
    const { rowCount } = await this.pool.query(
      `DELETE FROM ${this.schema}.jobs
       WHERE state = 'dead'
         AND ($1::text IS NULL OR queue = $1)
         AND ($2::timestamptz IS NULL OR updated_at < $2)`,
      [options.queue ?? null, options.olderThan ?? null],
    );
    return rowCount ?? 0;
  }

  /** Stops every worker, waiting for running jobs, and closes the pool if Turnero created it. */
  async close(): Promise<void> {
    await Promise.all([...this.workers].map((w) => w.stop()));
    await this.listener?.stop();
    if (this.ownsPool) await this.pool.end();
  }
}
