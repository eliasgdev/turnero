#!/usr/bin/env node
import { realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { Turnero } from './turnero.js';

const HELP = `Usage: turnero <command> [options]

Commands:
  stats               Jobs per queue and state
  dead [queue]        Dead jobs with their last error
  retry <id>...       Put dead jobs back in their queue
  remove <id>...      Delete jobs that are not running
  migrate             Create or update the tables

Options:
  --schema <name>     Postgres schema (default "turnero")
  -h, --help          Show this help

The connection is read from DATABASE_URL.`;

/** Runs a command and returns the exit code. */
export async function run(
  argv: string[],
  { databaseUrl, print = console.log }: { databaseUrl?: string; print?: (line: string) => void } = {},
): Promise<number> {
  let args;
  try {
    args = parseArgs({
      args: argv,
      allowPositionals: true,
      options: { schema: { type: 'string' }, help: { type: 'boolean', short: 'h' } },
    });
  } catch (error) {
    print((error as Error).message);
    return 2;
  }
  const [command, ...rest] = args.positionals;
  if (args.values.help || !command) {
    print(HELP);
    return args.values.help ? 0 : 2;
  }
  if (!databaseUrl) {
    print('DATABASE_URL is not set');
    return 2;
  }

  const turnero = new Turnero({ connectionString: databaseUrl, schema: args.values.schema });
  /** Applies `action` to every id; fails if any of them had no effect. */
  const each = async (done: string, action: (id: string) => Promise<boolean>): Promise<number> => {
    const bad = rest.filter((id) => !/^\d+$/.test(id));
    if (rest.length === 0 || bad.length > 0) {
      print(rest.length === 0 ? `Usage: turnero ${command} <id>...` : `Not a job id: ${bad.join(', ')}`);
      return 2;
    }
    let code = 0;
    for (const id of rest) {
      const ok = await action(id);
      print(ok ? `${id} ${done}` : `${id} not ${done}`);
      if (!ok) code = 1;
    }
    return code;
  };

  try {
    switch (command) {
      case 'stats': {
        const { rows } = await turnero.pool.query<{ queue: string; pending: number; running: number; dead: number }>(
          `SELECT queue,
                  count(*) FILTER (WHERE state = 'pending')::int AS pending,
                  count(*) FILTER (WHERE state = 'running')::int AS running,
                  count(*) FILTER (WHERE state = 'dead')::int AS dead
           FROM ${turnero.schema}.jobs GROUP BY queue ORDER BY queue`,
        );
        const width = Math.max(5, ...rows.map((r) => r.queue.length));
        const line = (queue: string, ...cells: (string | number)[]) =>
          queue.padEnd(width) + cells.map((c) => String(c).padStart(9)).join('');
        print(line('queue', 'pending', 'running', 'dead'));
        for (const r of rows) print(line(r.queue, r.pending, r.running, r.dead));
        return 0;
      }
      case 'dead':
        for (const job of await turnero.listDead(rest[0])) {
          const reason = job.lastError?.split('\n')[0] ?? '';
          print(`${job.id}  ${job.queue}  ${job.diedAt.toISOString()}  ${reason}`);
        }
        return 0;
      case 'retry':
        return await each('retried', (id) => turnero.retry(id));
      case 'remove':
        return await each('removed', (id) => turnero.remove(id));
      case 'migrate':
        await turnero.migrate();
        print('Tables are up to date');
        return 0;
      default:
        print(`Unknown command "${command}"\n\n${HELP}`);
        return 2;
    }
  } catch (error) {
    print((error as Error).message);
    return 1;
  } finally {
    await turnero.close();
  }
}

// npm runs the bin through a symlink, hence realpath.
if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  process.exitCode = await run(process.argv.slice(2), { databaseUrl: process.env.DATABASE_URL });
}
