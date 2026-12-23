import { afterEach, beforeEach, expect, it } from 'vitest';
import type { Turnero } from '../src/index.js';
import { run } from '../src/cli.js';
import { createTurnero, DATABASE_URL } from './helpers.js';

let turnero: Turnero;
let schema: string;
let cleanup: () => Promise<void>;

beforeEach(async () => {
  ({ turnero, schema, cleanup } = await createTurnero());
});
afterEach(async () => cleanup());

async function cli(...argv: string[]): Promise<{ code: number; out: string }> {
  const lines: string[] = [];
  const code = await run([...argv, '--schema', schema], { databaseUrl: DATABASE_URL, print: (l) => lines.push(l) });
  return { code, out: lines.join('\n') };
}

async function kill(): Promise<string> {
  const id = await turnero.add('email', {}, { maxAttempts: 1 });
  const worker = turnero.work('email', () => { throw new Error('mailbox full'); }, { pollIntervalMs: 20 });
  await new Promise((resolve) => worker.once('failed', resolve));
  await worker.stop();
  return id;
}

it('shows jobs per queue', async () => {
  await turnero.add('invoice', {});
  await kill();
  const { code, out } = await cli('stats');
  expect(code).toBe(0);
  expect(out).toMatch(/^email +0 +0 +1$/m);
  expect(out).toMatch(/^invoice +1 +0 +0$/m);
});

it('lists, retries and removes dead jobs', async () => {
  const id = await kill();
  expect((await cli('dead')).out).toMatch(new RegExp(`^${id}  email .*mailbox full$`));
  expect(await cli('retry', id)).toEqual({ code: 0, out: `${id} retried` });
  expect(await cli('retry', id)).toEqual({ code: 1, out: `${id} not retried` });
  expect(await cli('remove', id)).toEqual({ code: 0, out: `${id} removed` });
});

it('explains wrong usage', async () => {
  expect((await cli('retry')).code).toBe(2);
  expect((await cli('retry', 'abc')).out).toBe('Not a job id: abc');
  expect((await cli('nope')).out).toContain('Unknown command "nope"');
  expect(await run(['stats'], { print: () => {} })).toBe(2); // no DATABASE_URL
});
