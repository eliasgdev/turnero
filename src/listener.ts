import pg from 'pg';

const RECONNECT_MS = 2_000;

/**
 * Listens on its own connection for "there is a job in this queue" notices.
 *
 * It is only a shortcut: workers keep polling, so a lost notice or a dropped connection
 * costs at most one poll interval. That is why errors just schedule a reconnection.
 */
export class Listener {
  private client?: pg.Client;
  private timer?: NodeJS.Timeout;

  constructor(
    private readonly config: pg.ClientConfig,
    /** Quoted identifier. */
    private readonly channel: string,
    /** Called with a queue name, or undefined when any queue may have jobs. */
    private readonly onNotice: (queue?: string) => void,
  ) {}

  start(): void {
    if (!this.client && !this.timer) void this.connect();
  }

  /** Closes the connection. `start()` can be called again later. */
  async stop(): Promise<void> {
    clearTimeout(this.timer);
    this.timer = undefined;
    const client = this.client;
    this.client = undefined; // connect() and lost() ignore a client that is no longer the current one
    await client?.end().catch(() => {});
  }

  private async connect(): Promise<void> {
    const client = new pg.Client(this.config);
    this.client = client;
    const lost = () => {
      if (this.client !== client) return;
      this.client = undefined;
      client.end().catch(() => {});
      this.timer = setTimeout(() => {
        this.timer = undefined;
        this.start();
      }, RECONNECT_MS);
      this.timer.unref();
    };
    client.on('error', lost);
    client.on('end', lost);
    client.on('notification', ({ payload }) => this.onNotice(payload));
    try {
      await client.connect();
      if (this.client !== client) {
        await client.end();
        return;
      }
      await client.query(`LISTEN ${this.channel}`);
      this.onNotice(); // jobs may have arrived while nobody was listening
    } catch {
      lost();
    }
  }
}
