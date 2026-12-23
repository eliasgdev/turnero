import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { setTimeout as sleep } from 'node:timers/promises';
import type pg from 'pg';
import { Turnero } from '../src/index.js';
import { createTurnero, waitFor } from './helpers.js';

let turnero: Turnero;
let pool: pg.Pool;
let schema: string;
let cleanup: () => Promise<void>;

beforeEach(async () => {
  ({ turnero, pool, schema, cleanup } = await createTurnero());
});

afterEach(async () => {
  await cleanup();
});

const fast = { pollIntervalMs: 20, backoff: { baseDelayMs: 1, maxDelayMs: 5 } };

describe('migrate', () => {
  it('can run many times, even at the same moment', async () => {
    await Promise.all([turnero.migrate(), turnero.migrate(), turnero.migrate()]);
    const { rows } = await pool.query(`SELECT count(*)::int AS n FROM ${schema}.migrations`);
    expect(rows[0].n).toBe(2);
  });

  it('rejects schema names that could inject SQL', () => {
    expect(() => new Turnero({ pool, schema: 'x; DROP TABLE users' })).toThrow(/Invalid schema/);
  });
});

describe('add', () => {
  it('stores the job as pending', async () => {
    const id = await turnero.add('email', { to: 'ana@example.com' });
    const { rows } = await pool.query(`SELECT * FROM ${schema}.jobs WHERE id = $1`, [id]);
    expect(rows[0]).toMatchObject({ queue: 'email', state: 'pending', data: { to: 'ana@example.com' } });
  });

  it('disappears with a rolled back transaction', async () => {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await turnero.add('email', {}, { db: client });
      await client.query('ROLLBACK');
    } finally {
      client.release();
    }
    expect(await turnero.counts()).toEqual({ pending: 0, running: 0, dead: 0 });
  });

  it('is visible once the transaction commits', async () => {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await turnero.add('email', {}, { db: client });
      expect((await turnero.counts()).pending).toBe(0); // not committed yet
      await client.query('COMMIT');
    } finally {
      client.release();
    }
    expect((await turnero.counts()).pending).toBe(1);
  });
});

describe('work', () => {
  it('runs a job and removes it when it succeeds', async () => {
    await turnero.add('email', { to: 'ana@example.com' });
    const seen: unknown[] = [];
    turnero.work('email', (job) => void seen.push(job.data), fast);

    await waitFor(() => seen.length === 1);
    await waitFor(async () => (await turnero.counts()).pending + (await turnero.counts()).running === 0);
    expect(seen).toEqual([{ to: 'ana@example.com' }]);
  });

  it('only takes jobs from its own queue', async () => {
    await turnero.add('sms', {});
    const seen: string[] = [];
    turnero.work('email', (job) => void seen.push(job.queue), fast);
    await new Promise((r) => setTimeout(r, 200));
    expect(seen).toEqual([]);
    expect((await turnero.counts('sms')).pending).toBe(1);
  });

  it('runs higher priority first', async () => {
    await turnero.add('q', 'low', { priority: 0 });
    await turnero.add('q', 'high', { priority: 10 });
    await turnero.add('q', 'mid', { priority: 5 });
    const order: unknown[] = [];
    turnero.work('q', (job) => void order.push(job.data), fast);
    await waitFor(() => order.length === 3);
    expect(order).toEqual(['high', 'mid', 'low']);
  });

  it('waits for runAt', async () => {
    await turnero.add('q', 'later', { delayMs: 400 });
    const seenAt: number[] = [];
    const start = Date.now();
    turnero.work('q', () => void seenAt.push(Date.now() - start), fast);
    await waitFor(() => seenAt.length === 1);
    expect(seenAt[0]).toBeGreaterThanOrEqual(350);
  });

  it('retries failures until the handler succeeds', async () => {
    await turnero.add('q', {});
    const attempts: number[] = [];
    turnero.work(
      'q',
      (job) => {
        attempts.push(job.attempt);
        if (job.attempt < 3) throw new Error('temporary');
      },
      fast,
    );
    await waitFor(() => attempts.length === 3);
    await waitFor(async () => (await turnero.counts()).pending === 0);
    expect(attempts).toEqual([1, 2, 3]);
  });

  it('marks the job dead after maxAttempts, keeping the last error', async () => {
    const id = await turnero.add('q', {}, { maxAttempts: 2 });
    const worker = turnero.work(
      'q',
      () => {
        throw new Error('SMTP down');
      },
      fast,
    );
    const retries: boolean[] = [];
    worker.on('failed', (_job, _error, willRetry) => retries.push(willRetry));

    await waitFor(async () => (await turnero.counts()).dead === 1);
    const { rows } = await pool.query(`SELECT attempts, last_error FROM ${schema}.jobs WHERE id = $1`, [id]);
    expect(rows[0].attempts).toBe(2);
    expect(rows[0].last_error).toContain('SMTP down');
    expect(retries).toEqual([true, false]);
  });

  it('never gives the same job to two workers', async () => {
    const total = 300;
    for (let i = 0; i < total; i += 100) {
      await pool.query(
        `INSERT INTO ${schema}.jobs (queue, data) SELECT 'q', to_jsonb(g) FROM generate_series($1::int, $2::int) g`,
        [i, i + 99],
      );
    }
    const runs = new Map<number, number>();
    const handler = async (job: { data: unknown }) => {
      runs.set(job.data as number, (runs.get(job.data as number) ?? 0) + 1);
      await new Promise((r) => setTimeout(r, Math.random() * 3));
    };
    for (let w = 0; w < 4; w++) turnero.work('q', handler, { ...fast, concurrency: 5 });

    await waitFor(() => runs.size === total, 20_000);
    await turnero.close();
    expect([...runs.values()].every((n) => n === 1)).toBe(true);
  });

  it('retries jobs whose worker died (expired lease)', async () => {
    const id = await turnero.add('q', 'orphan');
    // Simulate a worker that claimed the job and then crashed.
    await pool.query(
      `UPDATE ${schema}.jobs SET state = 'running', attempts = 1, lock_token = gen_random_uuid(),
       locked_until = now() - interval '1 second' WHERE id = $1`,
      [id],
    );
    const seen: number[] = [];
    turnero.work('q', (job) => void seen.push(job.attempt), fast);
    await waitFor(() => seen.length === 1);
    expect(seen).toEqual([2]);
  });

  it('ignores the late result of a worker that lost its lease', async () => {
    const id = await turnero.add('q', {});
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const worker = turnero.work('q', () => gate, fast);
    await waitFor(async () => (await turnero.counts()).running === 1);

    // Another worker takes over after the lease expired.
    await pool.query(`UPDATE ${schema}.jobs SET lock_token = gen_random_uuid() WHERE id = $1`, [id]);
    release();
    await worker.stop();

    const { rows } = await pool.query(`SELECT state FROM ${schema}.jobs WHERE id = $1`, [id]);
    expect(rows[0]?.state).toBe('running'); // still owned by the new run, not deleted
  });

  it('stop() waits for the running job to finish', async () => {
    await turnero.add('q', {});
    let finished = false;
    const worker = turnero.work(
      'q',
      async () => {
        await new Promise((r) => setTimeout(r, 200));
        finished = true;
      },
      fast,
    );
    await waitFor(async () => (await turnero.counts()).running === 1);
    await worker.stop();
    expect(finished).toBe(true);
  });
});

describe('unique jobs', () => {
  it('returns the existing job, even with simultaneous calls', async () => {
    const ids = await Promise.all(
      Array.from({ length: 10 }, (_, n) => turnero.add('invoice', { n }, { key: 'invoice-123' })),
    );
    expect(new Set(ids).size).toBe(1);
    expect((await turnero.counts()).pending).toBe(1);
  });

  it('is per queue, and frees the key when the job ends', async () => {
    const first = await turnero.add('invoice', {}, { key: 'a' });
    expect(await turnero.add('email', {}, { key: 'a' })).not.toBe(first);
    turnero.work('invoice', () => {}, fast);
    await waitFor(async () => (await turnero.counts('invoice')).pending === 0 && (await turnero.counts('invoice')).running === 0);
    expect(await turnero.add('invoice', {}, { key: 'a', delayMs: 60_000 })).not.toBe(first);
  });
});

describe('lease', () => {
  it('can be extended from the handler', async () => {
    let extended: boolean | undefined;
    let secondsLeft = 0;
    await turnero.add('video', {});
    const worker = turnero.work('video', async (job) => {
      extended = await job.extendLease(600);
      const { rows } = await pool.query(
        `SELECT extract(epoch FROM locked_until - now())::float AS s FROM ${schema}.jobs WHERE id = $1`, [job.id]);
      secondsLeft = rows[0].s;
    }, { ...fast, leaseSeconds: 5 });
    await new Promise((resolve) => worker.once('completed', resolve));
    expect(extended).toBe(true);
    expect(secondsLeft).toBeGreaterThan(590);
  });

  it('cannot be extended once another worker has the job', async () => {
    let extended: boolean | undefined;
    await turnero.add('video', {});
    const worker = turnero.work('video', async (job) => {
      await pool.query(`UPDATE ${schema}.jobs SET lock_token = gen_random_uuid() WHERE id = $1`, [job.id]);
      extended = await job.extendLease();
    }, fast);
    await new Promise((resolve) => worker.once('completed', resolve));
    expect(extended).toBe(false);
  });

  it('is renewed by the heartbeat while the handler runs', async () => {
    const left = async () => (await pool.query(
      `SELECT extract(epoch FROM locked_until - now())::float AS s FROM ${schema}.jobs`)).rows[0].s as number;
    let afterLease = 0;
    await turnero.add('video', {});
    const worker = turnero.work('video', async () => {
      await sleep(900); // longer than the lease
      afterLease = await left();
    }, { ...fast, leaseSeconds: 0.6, heartbeat: true });
    await new Promise((resolve) => worker.once('completed', resolve));
    expect(afterLease).toBeGreaterThan(0);
  });
});

describe('dead jobs', () => {
  /** Adds a job that fails its only attempt. */
  async function kill(queue: string, options = {}): Promise<string> {
    const id = await turnero.add(queue, { queue }, { maxAttempts: 1, ...options });
    const worker = turnero.work(queue, () => { throw new Error('boom'); }, fast);
    await new Promise((resolve) => worker.once('failed', resolve));
    await worker.stop();
    return id;
  }

  it('are listed with their last error, latest first', async () => {
    const a = await kill('a');
    const b = await kill('b');
    expect((await turnero.listDead()).map((j) => j.id)).toEqual([b, a]);
    const [job] = await turnero.listDead('a');
    expect(job).toMatchObject({ id: a, queue: 'a', data: { queue: 'a' }, attempts: 1, maxAttempts: 1 });
    expect(job!.lastError).toContain('boom');
    expect(await turnero.listDead(undefined, 1)).toHaveLength(1);
  });

  it('run again after retry', async () => {
    const id = await kill('a');
    expect(await turnero.retry(id)).toBe(true);
    expect(await turnero.retry(id)).toBe(false); // no longer dead
    const attempts: number[] = [];
    const worker = turnero.work('a', (job) => { attempts.push(job.attempt); }, fast);
    await new Promise((resolve) => worker.once('completed', resolve));
    expect(attempts).toEqual([1]);
  });

  it('are not retried when a newer job took their key', async () => {
    const id = await kill('a', { key: 'k' });
    await turnero.add('a', {}, { key: 'k' });
    expect(await turnero.retry(id)).toBe(false);
    expect((await turnero.listDead()).map((j) => j.id)).toEqual([id]);
  });

  it('can be removed one by one or purged', async () => {
    const a = await kill('a');
    await kill('b');
    await kill('c');
    const waiting = await turnero.add('a', {});
    expect(await turnero.remove(a)).toBe(true);
    expect(await turnero.remove(a)).toBe(false);
    expect(await turnero.purgeDead({ olderThan: new Date(Date.now() - 60_000) })).toBe(0);
    expect(await turnero.purgeDead({ queue: 'b' })).toBe(1);
    expect(await turnero.purgeDead()).toBe(1);
    expect(await turnero.counts()).toEqual({ pending: 1, running: 0, dead: 0 });
    expect(await turnero.remove(waiting)).toBe(true); // a pending job can be cancelled
  });
});

describe('notify', () => {
  const slowPoll = { pollIntervalMs: 60_000 };
  const listeners = async () => (await pool.query(
    `SELECT pid FROM pg_stat_activity WHERE query = $1`, [`LISTEN "${schema}"`])).rows as { pid: number }[];

  it('wakes an idle worker long before its next poll', async () => {
    const worker = turnero.work('email', () => {}, slowPoll);
    await waitFor(async () => (await listeners()).length === 1);
    await sleep(100); // let the worker go idle
    const done = new Promise((resolve) => worker.once('completed', resolve));
    const start = Date.now();
    await turnero.add('email', {});
    await done;
    expect(Date.now() - start).toBeLessThan(2_000);
  });

  it('reconnects when the connection drops, and catches up', async () => {
    const worker = turnero.work('email', () => {}, slowPoll);
    await waitFor(async () => (await listeners()).length === 1);
    await sleep(100);
    await pool.query('SELECT pg_terminate_backend($1)', [(await listeners())[0]!.pid]);
    const done = new Promise((resolve) => worker.once('completed', resolve));
    await turnero.add('email', {});
    await done;
  });

  it('closes its connection with the last worker, and reopens it with a new one', async () => {
    const [a, b] = [turnero.work('a', () => {}, slowPoll), turnero.work('b', () => {}, slowPoll)];
    await waitFor(async () => (await listeners()).length === 1);
    await a.stop();
    expect(await listeners()).toHaveLength(1);
    await b.stop();
    await waitFor(async () => (await listeners()).length === 0);
    const c = turnero.work('c', () => {}, slowPoll);
    await waitFor(async () => (await listeners()).length === 1);
    // Stopping while it is still connecting must not leave a connection behind either.
    await c.stop();
    await turnero.work('d', () => {}, slowPoll).stop();
    await waitFor(async () => (await listeners()).length === 0);
  });

  it('can be turned off', async () => {
    const quiet = new Turnero({ pool, schema, notify: false });
    await quiet.add('email', {});
    const worker = quiet.work('email', () => {}, fast);
    await new Promise((resolve) => worker.once('completed', resolve));
    expect(await listeners()).toHaveLength(0);
    await quiet.close();
  });
});
