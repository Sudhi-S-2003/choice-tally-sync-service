import { Injectable, OnModuleInit, OnModuleDestroy, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import Redis from 'ioredis';
import { readFileSync } from 'fs';

@Injectable()
export class RedisService implements OnModuleInit, OnModuleDestroy {
  private client: Redis;
  private readonly logger = new Logger(RedisService.name);
  private connected: boolean | null = null;
  private closing = false;

  constructor(private readonly config: ConfigService) {}

  async onModuleInit() {
    const host = this.config.get<string>('REDIS_HOST', 'localhost');
    const port = this.config.get<number>('REDIS_PORT', 6379);
    const password = this.config.get<string>('REDIS_PASSWORD');
    const caFile = this.config.get<string>('REDIS_TLS_CA_FILE');
    const tls = this.config.get<string>('REDIS_TLS') === 'true' || !!caFile;

    this.client = new Redis({
      host,
      port,
      password: password || undefined,
      // Optional: unset connects as before. A private CA comes from REDIS_TLS_CA_FILE
      ...(tls ? { tls: caFile ? { ca: [readFileSync(caFile, 'utf8')] } : {} } : {}),
      lazyConnect: true,
      retryStrategy: (times) => Math.min(times * 100, 3000),
      // Fail fast during an outage instead of queueing behind retries; callers decide what a miss means
      enableOfflineQueue: false,
      maxRetriesPerRequest: 1,
      commandTimeout: 500,
    });
    // ioredis retries for ever, so only the change is logged. The message can be blank (Node's AggregateError); the code is not.
    this.client.on('error', (err: any) => this.markDown(err.code ?? err.name));
    this.client.on('close', () => this.markDown('CONNECTION_CLOSED'));
    this.client.on('ready', () => this.markUp(host, port));

    try {
      await this.client.connect();
    } catch (err: any) {
      this.markDown(err.code ?? err.name);
    }
  }

  async onModuleDestroy() {
    this.closing = true;
    try {
      await this.client?.quit();
    } catch {
      // Not connected, and with no offline queue quit cannot be sent; disconnect also stops the retry timer
      this.client?.disconnect();
    }
  }

  private markDown(code: string) {
    if (this.closing || this.connected === false) return;
    this.connected = false;
    this.logger.error(`Redis connection down (${code})`);
  }

  private markUp(host: string, port: number) {
    if (this.connected === true) return;
    const recovered = this.connected === false;
    this.connected = true;
    this.logger.log(recovered ? 'Redis connection recovered' : `Connected to Redis at ${host}:${port}`);
  }

  getClient(): Redis {
    return this.client;
  }

  async ping(): Promise<string> {
    return this.client.ping();
  }

  async get(key: string): Promise<string | null> {
    return this.client.get(key);
  }

  async set(key: string, value: string, ttlSeconds?: number): Promise<'OK' | null> {
    if (ttlSeconds) {
      return this.client.set(key, value, 'EX', ttlSeconds);
    }
    return this.client.set(key, value);
  }

  /** Counts one more in a window that starts with the first count and lasts ttlSeconds. */
  async incrWithTtl(key: string, ttlSeconds: number): Promise<number> {
    const [[incrErr, count], [expireErr]] = (await this.client.multi().incr(key).expire(key, ttlSeconds, 'NX').exec()) ?? [[new Error('No reply'), 0], [null]];
    if (incrErr || expireErr) throw incrErr ?? expireErr;
    return Number(count);
  }

  /** Seconds left before the key expires; -1 with no expiry, -2 when the key does not exist. */
  async ttl(key: string): Promise<number> {
    return this.client.ttl(key);
  }

  async del(key: string): Promise<number> {
    return this.client.del(key);
  }

  async delByPattern(pattern: string): Promise<number> {
    let cursor = '0';
    let totalDeleted = 0;
    do {
      const [nextCursor, keys] = await this.client.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
      cursor = nextCursor;
      if (keys.length > 0) {
        const deleted = await this.client.del(...keys);
        totalDeleted += deleted;
      }
    } while (cursor !== '0');
    return totalDeleted;
  }
}
