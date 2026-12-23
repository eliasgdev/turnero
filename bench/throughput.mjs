// Measures how many jobs per second turnero adds and processes on this machine.
//   npm run bench -- [jobs] [concurrency]
import pg from 'pg';
import { Turnero } from '../dist/index.js';

const total = Number(process.argv[2] ?? 5_000);
const concurrency = Number(process.argv[3] ?? 20);
if (!Number.isInteger(total) || total < 1 || !Number.isInteger(concurrency) || concurrency < 1) {
  console.error('Usage: npm run bench -- [jobs] [concurrency]');
  process.exit(2);
}

const connectionString = process.env.DATABASE_URL ?? 'postgres://turnero:turnero@localhost:55433/turnero';
const pool = new pg.Pool({ connectionString, max: concurrency });
const schema = `bench_${process.pid}`;
const turnero = new Turnero({ pool, schema });
const rate = (start) => Math.round(total / ((performance.now() - start) / 1000)).toLocaleString('en');

try {
  await turnero.migrate();

  let next = 0;
  let start = performance.now();
  await Promise.all(Array.from({ length: concurrency }, async () => {
    while (next < total) await turnero.add('bench', { n: next++ });
  }));
  console.log(`add      ${rate(start)} jobs/s`);

  let done = 0;
  start = performance.now();
  await new Promise((resolve) => {
    turnero.work('bench', () => {}, { concurrency }).on('completed', () => {
      if (++done === total) resolve();
    });
  });
  console.log(`process  ${rate(start)} jobs/s`);
  console.log(`(${total} jobs, concurrency ${concurrency}, Node ${process.version})`);
} finally {
  await turnero.close();
  await pool.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
  await pool.end();
}
