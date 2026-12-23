# turnero

English · [Español](README.es.md)

[![CI](https://github.com/eliasgdev/turnero/actions/workflows/ci.yml/badge.svg)](https://github.com/eliasgdev/turnero/actions/workflows/ci.yml)
![Postgres 14+](https://img.shields.io/badge/postgres-14%2B-336791?logo=postgresql&logoColor=white)
![Node 20+](https://img.shields.io/badge/node-20%2B-339933?logo=node.js&logoColor=white)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**A job queue for Node.js that lives in the PostgreSQL you already have.** No Redis, no broker, and jobs can be enqueued inside your own transactions.

> *Turnero* is the Colombian word for the ticket dispenser that hands out turns in a bank or a clinic: everyone gets exactly one number and is served once.

```ts
const turnero = new Turnero({ pool });
await turnero.migrate();

await turnero.add('send-email', { to: 'ana@example.com' });

turnero.work('send-email', async (job) => {
  await mailer.send(job.data.to);
});
```

## Why a queue in Postgres?

The usual way to send an email after saving an order has a hole in it:

```ts
await db.query('INSERT INTO orders ...');   // 1. commit the order
await redisQueue.add('send-email', ...);    // 2. crash here and the email is never sent
```

Two systems cannot commit together. With turnero the job is a row in the same database, so it commits or rolls back **with** your data:

```ts
await client.query('BEGIN');
const order = await client.query('INSERT INTO orders ... RETURNING id');
await turnero.add('send-email', { orderId: order.rows[0].id }, { db: client });
await client.query('COMMIT'); // both rows or neither
```

It also means one less service to run, monitor and pay for. A Postgres queue is enough for most applications ([measure yours](#benchmark)); if you need far more, or fan-out to many consumers, use a real broker.

## Features

- **Transactional enqueue** with `{ db: client }`.
- **Safe concurrency** with `FOR UPDATE SKIP LOCKED`: any number of workers and processes, each job claimed once, workers never block each other.
- **Retries** with exponential backoff and full jitter, then a `dead` state that keeps the last error.
- **Unique jobs** with a deduplication `key`.
- **Instant start**: idle workers wake up with `LISTEN/NOTIFY`, and polling stays as a fallback.
- **Long jobs**: `job.extendLease()` or an automatic heartbeat.
- **Dead jobs** can be listed, retried and purged from the API or the command line.
- **Crash recovery**: jobs of a worker that died are retried when their lease expires.
- **Stale-result protection**: every claim gets a `lock_token`, so a slow worker whose lease expired cannot delete or overwrite the new run.
- **Priorities and delayed jobs** (`priority`, `runAt`, `delayMs`).
- **Graceful shutdown**: `stop()` waits for running jobs.
- **Versioned migrations** that are safe to run from several instances at boot.
- Written in TypeScript, `pg` is the only (peer) dependency.

## Install

turnero is not on npm yet ([#10](https://github.com/eliasgdev/turnero/issues/10)). Build it from source:

```bash
git clone https://github.com/eliasgdev/turnero.git
cd turnero && npm install && npm run build
```

Requires Node.js 20+ and PostgreSQL 14+.

## Usage

```ts
import pg from 'pg';
import { Turnero } from 'turnero';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const turnero = new Turnero({ pool });
await turnero.migrate(); // creates the "turnero" schema; safe on every boot

// Enqueue
await turnero.add('resize-image', { key: 'photos/1.jpg' }, {
  priority: 10,            // higher runs first
  delayMs: 60_000,         // or runAt: new Date(...)
  maxAttempts: 3,          // default 5
  key: 'photos/1.jpg',     // skip if a pending or running job of this queue has the same key
});

// Process
const worker = turnero.work('resize-image', async (job) => {
  console.log(job.id, job.data, `attempt ${job.attempt}/${job.maxAttempts}`);
  // throw to retry
}, {
  concurrency: 5,          // default 1
  leaseSeconds: 300,       // time a job may run before it is considered lost
  heartbeat: true,         // renew the lease while the handler runs; default false
});

worker.on('failed', (job, error, willRetry) => console.warn(job.id, error, willRetry));

// Shutdown
process.on('SIGTERM', () => turnero.close());
```

A complete example is in [`examples/orders.mjs`](examples/orders.mjs).

### Dead jobs

```ts
for (const job of await turnero.listDead('resize-image')) {
  console.log(job.id, job.lastError);
  await turnero.retry(job.id);
}
await turnero.purgeDead({ olderThan: new Date(Date.now() - 30 * 24 * 3600 * 1000) });
```

Or from the terminal, with `DATABASE_URL` set:

```bash
node dist/cli.js stats
node dist/cli.js dead resize-image
node dist/cli.js retry 1042 1043
```

### Behind PgBouncer

`LISTEN` does not work through a transaction pooler. Pass `notify: false` and workers only poll.

### API

| | |
|---|---|
| `new Turnero({ pool?, connectionString?, schema?, notify? })` | Uses your pool or creates one. Tables go to `schema` (default `turnero`). `notify` (default true) uses one extra connection per process with workers. |
| `migrate()` | Creates or updates the tables. |
| `add(queue, data, options?)` | Enqueues and returns the job id. Options: `db`, `key`, `priority`, `runAt`, `delayMs`, `maxAttempts`. |
| `work(queue, handler, options?)` | Starts a `Worker`. Options: `concurrency`, `pollIntervalMs`, `leaseSeconds`, `heartbeat`, `backoff`, `onError`. |
| `counts(queue?)` | `{ pending, running, dead }`. |
| `listDead(queue?, limit?)` | Jobs that ran out of attempts, latest first (100 by default). |
| `retry(id)` | Puts a dead job back in its queue with its attempts reset. |
| `remove(id)` | Deletes a job that is not running. |
| `purgeDead({ queue?, olderThan? })` | Deletes dead jobs and returns how many. |
| `job.extendLease(seconds?)` | Keeps the job longer. `false` means the lease was already lost. |
| `close()` | Stops all workers and closes the pool if turnero created it. |
| `worker.stop()` | Stops claiming jobs and waits for the running ones. |
| Worker events | `completed (job, result)`, `failed (job, error, willRetry)`, `stopped ()`. |

## Guarantees

Delivery is **at least once**. If a worker finishes the work and dies before recording it, the job runs again after its lease expires. Write handlers so that running twice is harmless, for example by checking whether the email for that order was already sent.

Successful jobs are deleted. Dead jobs stay in the table with `last_error` until you remove them.

A `key` prevents duplicates only while the first job is pending or running. If you enqueue inside a transaction with a key that already exists, that job stays locked until you commit, so keep the transaction short.

## How it works

Each job is a row in `turnero.jobs`. A worker claims a batch in one statement:

```sql
WITH next AS (
  SELECT id FROM turnero.jobs
  WHERE queue = $1 AND state = 'pending' AND run_at <= now()
  ORDER BY priority DESC, run_at, id
  LIMIT $2
  FOR UPDATE SKIP LOCKED          -- rows locked by another worker are skipped, not waited on
)
UPDATE turnero.jobs j
SET state = 'running', attempts = attempts + 1,
    lock_token = gen_random_uuid(), locked_until = now() + make_interval(secs => $3)
FROM next WHERE j.id = next.id
RETURNING j.*;
```

The claim commits right away, so no transaction stays open while your handler runs. Completing or failing a job only touches the row if its `lock_token` still matches. The table uses a partial index on pending jobs, `fillfactor = 70` and aggressive autovacuum, because a queue table is rewritten constantly.

## Roadmap

- [x] `LISTEN/NOTIFY` so idle workers wake up instantly instead of polling ([#1](https://github.com/eliasgdev/turnero/issues/1))
- [ ] Recurring jobs (cron syntax) ([#2](https://github.com/eliasgdev/turnero/issues/2))
- [x] Unique jobs with a deduplication key ([#3](https://github.com/eliasgdev/turnero/issues/3))
- [x] Heartbeat to extend the lease of long jobs ([#4](https://github.com/eliasgdev/turnero/issues/4))
- [x] Retry and delete dead jobs from the API ([#5](https://github.com/eliasgdev/turnero/issues/5))
- [ ] Web dashboard ([#6](https://github.com/eliasgdev/turnero/issues/6))
- [x] CLI (`turnero stats`, `turnero retry`) ([#7](https://github.com/eliasgdev/turnero/issues/7))
- [x] Benchmarks ([#8](https://github.com/eliasgdev/turnero/issues/8))
- [x] Docs in Spanish ([#9](https://github.com/eliasgdev/turnero/issues/9))
- [ ] Publish to npm ([#10](https://github.com/eliasgdev/turnero/issues/10))

## Benchmark

```bash
npm run bench -- 5000 20   # jobs, concurrency
```

It adds the jobs one by one and processes them with an empty handler. On a laptop (Ryzen 3 7320U, Postgres 17 in a container, other programs open) it gave 330 to 560 jobs/s added and 650 to 2,160 jobs/s processed. The disk matters most, because each job is its own commit.

## Development

```bash
npm install
npm run db:start   # Postgres 17 on port 55433 (podman or docker)
npm test
```

Tests run against a real Postgres, each on its own schema. Set `DATABASE_URL` to use another server.

## License

[MIT](LICENSE) © Elias Gutiérrez

---

<a href="https://avirexis.com/?utm_source=github&utm_medium=readme&utm_campaign=turnero"><picture><source media="(prefers-color-scheme: dark)" srcset="https://avirexis.com/avx-logo-nav-white.png"><img src="https://avirexis.com/avx-logo-nav.png" alt="Avirexis" height="22"></picture></a>

Built by [Avirexis](https://avirexis.com/?utm_source=github&utm_medium=readme&utm_campaign=turnero), business management software made in Colombia.
