import { AsyncLocalStorage } from 'async_hooks';
import { randomUUID } from 'crypto';

/** Fields of the request or Kafka message being handled; the root logger adds them to every line. */
export interface LogContext {
  traceId: string | null;
  // The book requested (X-Company-Id), not proof of access (AGENT.md §3.6)
  companyId: string | null;
  userId: string | null;
}

const storage = new AsyncLocalStorage<LogContext>();

const SAFE_ID = /^[A-Za-z0-9._:-]{1,64}$/;

// X-Request-Id is the standard name; the others are accepted from callers that use them
const INBOUND_TRACE_HEADERS = ['x-request-id', 'x-correlation-id', 'x-trace-id'];

/** Outbound HTTP header and Kafka message header. */
export const TRACE_HEADER = 'x-request-id';

export function runWithLogContext<T>(context: LogContext, fn: () => T): T {
  return storage.run(context, fn);
}

export function currentLogContext(): LogContext | undefined {
  return storage.getStore();
}

export function currentTraceId(): string | undefined {
  return storage.getStore()?.traceId ?? undefined;
}

/** Client input is untrusted: only short, plain ids reach the logs and response headers. */
export function safeId(value: unknown): string | null {
  return typeof value === 'string' && SAFE_ID.test(value) ? value : null;
}

export function resolveTraceId(headers: Record<string, unknown>): string {
  for (const name of INBOUND_TRACE_HEADERS) {
    const id = safeId(headers[name]);
    if (id) return id;
  }
  return randomUUID();
}

/** Called by JwtAuthGuard once the token and session are verified. */
export function setLogUserId(userId: string): void {
  const context = storage.getStore();
  if (context) context.userId = userId;
}
