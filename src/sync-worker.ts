import type { JsonStore } from './store.js';
import type {
  EntityType,
  OutboxJob,
  PortalSaveInput,
  PortalSaveResult,
  WebhookPayload,
} from './types.js';
import type { WebhookHandler } from './webhook-handler.js';

export function savePortalEdit(store: JsonStore, input: PortalSaveInput): PortalSaveResult {
  return store.portalSave(input);
}

function sobjectPathFor(entityType: EntityType): string {
  return entityType === 'customer' ? 'Account' : 'Contact';
}

function sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0 || signal?.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = (): void => {
      clearTimeout(timer);
      resolve();
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

export class TokenBucketRateLimiter {
  private readonly maxRatePerSec: number;
  private readonly minRatePerSec: number;
  private readonly maxBurst: number;
  private currentRatePerSec: number;
  private capacity: number;
  private tokens: number;
  private lastRefillMs: number;

  constructor(ratePerSec: number, minRatePerSec = 1, burstCapacity = 1) {
    this.maxRatePerSec = Math.max(1, ratePerSec);
    this.minRatePerSec = Math.max(0.5, Math.min(minRatePerSec, this.maxRatePerSec));
    this.maxBurst = Math.max(1, burstCapacity);
    this.currentRatePerSec = this.maxRatePerSec;
    this.capacity = Math.min(this.maxBurst, Math.max(1, Math.floor(this.currentRatePerSec)));
    this.tokens = this.capacity;
    this.lastRefillMs = Date.now();
  }

  public get rate(): number {
    return this.currentRatePerSec;
  }

  private refill(): void {
    const now = Date.now();
    const elapsedSec = Math.max(0, (now - this.lastRefillMs) / 1_000);
    this.tokens = Math.min(this.capacity, this.tokens + elapsedSec * this.currentRatePerSec);
    this.lastRefillMs = now;
  }

  /** Halves the token refill rate on 429 (AIMD backoff). */
  public throttleDown(): void {
    this.refill();
    this.currentRatePerSec = Math.max(this.minRatePerSec, this.currentRatePerSec / 2);
    this.capacity = Math.min(this.maxBurst, Math.max(1, Math.floor(this.currentRatePerSec)));
    this.tokens = Math.min(this.tokens, this.capacity);
  }

  /** Gradually ramps rate back up toward maxRatePerSec after successful responses. */
  public recoverRate(): void {
    if (this.currentRatePerSec >= this.maxRatePerSec) return;
    this.currentRatePerSec = Math.min(this.maxRatePerSec, this.currentRatePerSec + 0.5);
    this.capacity = Math.min(this.maxBurst, Math.max(1, Math.floor(this.currentRatePerSec)));
  }

  public async acquire(signal?: AbortSignal): Promise<boolean> {
    while (!signal?.aborted) {
      this.refill();
      if (this.tokens >= 1) {
        this.tokens -= 1;
        return true;
      }
      const missingTokens = 1 - this.tokens;
      const waitMs = Math.ceil((missingTokens / this.currentRatePerSec) * 1_000);
      await sleepAbortable(Math.max(10, waitMs), signal);
    }
    return false;
  }
}

export interface SyncWorkerOptions {
  store: JsonStore;
  salesforceBaseUrl: string;
  webhookHandler?: WebhookHandler | undefined;
  integrationUserId?: string | undefined;
  /** Target outbound req/sec (default 4, safely under FakeSalesforce's 5 req/sec). */
  rateLimitPerSec?: number | undefined;
  /** How often to poll outbox when idle (ms). Default: 50ms. */
  pollIntervalMs?: number | undefined;
  /** Base exponential backoff delay on 429/503 (ms). Default: 150ms. */
  baseBackoffMs?: number | undefined;
  /** Maximum backoff delay (ms). Default: 5000ms. */
  maxBackoffMs?: number | undefined;
  /** Lease timeout for recovering crashed in_flight jobs (ms). Default: 120_000ms. */
  staleLeaseMs?: number | undefined;
  /** Consecutive 5xx/network failures before tripping circuit breaker. Default: 5. */
  circuitBreakerThreshold?: number | undefined;
  /** How long circuit stays open before probing (ms). Default: 1000ms. */
  circuitCooldownMs?: number | undefined;
}

export interface SyncWorkerStats {
  processed: number;
  succeeded: number;
  retried: number;
  rateLimited: number;
  outageErrors: number;
  deadLettered: number;
}

interface SfQueryAllResponse {
  totalSize: number;
  done: boolean;
  records: Array<{
    sfId: string;
    entityType: EntityType;
    fields: Record<string, string | number | boolean | null>;
    systemModstamp: string;
    lastModifiedById: string;
    syncNonce: string | null;
    isDeleted: boolean;
  }>;
}

export class SyncWorker {
  private readonly store: JsonStore;
  private readonly salesforceBaseUrl: string;
  private readonly webhookHandler: WebhookHandler | undefined;
  private readonly integrationUserId: string;
  private readonly rateLimiter: TokenBucketRateLimiter;
  private readonly pollIntervalMs: number;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly staleLeaseMs: number;
  private readonly circuitBreakerThreshold: number;
  private readonly circuitCooldownMs: number;

  private running = false;
  private abortController: AbortController | null = null;
  private loopPromise: Promise<void> | null = null;
  private wakeResolver: (() => void) | null = null;

  private consecutiveOutageFailures = 0;
  private circuitOpenUntilMs = 0;

  public readonly stats: SyncWorkerStats = {
    processed: 0,
    succeeded: 0,
    retried: 0,
    rateLimited: 0,
    outageErrors: 0,
    deadLettered: 0,
  };

  constructor(options: SyncWorkerOptions) {
    this.store = options.store;
    this.salesforceBaseUrl = options.salesforceBaseUrl.replace(/\/+$/, '');
    this.webhookHandler = options.webhookHandler;
    this.integrationUserId = options.integrationUserId ?? 'sf-integration-user';
    this.rateLimiter = new TokenBucketRateLimiter(options.rateLimitPerSec ?? 4);
    this.pollIntervalMs = options.pollIntervalMs ?? 50;
    this.baseBackoffMs = options.baseBackoffMs ?? 150;
    this.maxBackoffMs = options.maxBackoffMs ?? 5_000;
    this.staleLeaseMs = options.staleLeaseMs ?? 120_000;
    this.circuitBreakerThreshold = options.circuitBreakerThreshold ?? 5;
    this.circuitCooldownMs = options.circuitCooldownMs ?? 1_000;
  }

  public get currentRateLimitPerSec(): number {
    return this.rateLimiter.rate;
  }

  public savePortalEdit(input: PortalSaveInput): PortalSaveResult {
    const result = savePortalEdit(this.store, input);
    this.wakeUp();
    return result;
  }

  public wakeUp(): void {
    if (this.wakeResolver) {
      this.wakeResolver();
      this.wakeResolver = null;
    }
  }

  public start(): void {
    if (this.running) return;
    this.running = true;
    this.abortController = new AbortController();

    // Recover any in-flight jobs left behind if a previous worker crashed.
    this.store.reclaimStaleInFlight(this.staleLeaseMs);

    this.loopPromise = this.runLoop(this.abortController.signal);
  }

  public async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    this.wakeUp();
    this.abortController?.abort();

    if (this.loopPromise) {
      await this.loopPromise;
      this.loopPromise = null;
    }
    this.abortController = null;
  }

  private computeBackoffMs(attempts: number, retryAfterHeader?: string | null): number {
    if (retryAfterHeader) {
      const sec = Number(retryAfterHeader);
      if (!Number.isNaN(sec) && sec > 0) {
        return sec * 1_000;
      }
    }
    const exp = Math.min(this.maxBackoffMs, this.baseBackoffMs * 2 ** attempts);
    const jitter = Math.floor(Math.random() * Math.max(25, exp * 0.25));
    return exp + jitter;
  }

  private updateClockOffset(sfTimeIso: string | null, isSecondPrecisionHeader = false): void {
    if (!sfTimeIso) return;
    const sfServerMs = Date.parse(sfTimeIso);
    if (Number.isNaN(sfServerMs)) return;

    const observedOffsetMs = Date.now() - sfServerMs;
    // HTTP Date headers truncate sub-second precision (up to 999ms); ignore sub-1.5s jitter.
    if (isSecondPrecisionHeader && Math.abs(observedOffsetMs) < 1_500) {
      return;
    }

    this.store.transact((draft) => {
      draft.sfClockOffsetMs =
        draft.sfClockOffsetMs === 0
          ? observedOffsetMs
          : Math.round(draft.sfClockOffsetMs * 0.5 + observedOffsetMs * 0.5);
    });
  }

  private async waitForNextPoll(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return;
    await Promise.race([
      sleepAbortable(this.pollIntervalMs, signal),
      new Promise<void>((resolve) => {
        this.wakeResolver = resolve;
      }),
    ]);
    this.wakeResolver = null;
  }

  private async runLoop(signal: AbortSignal): Promise<void> {
    while (this.running && !signal.aborted) {
      const nowMs = Date.now();
      if (this.circuitOpenUntilMs > nowMs) {
        await sleepAbortable(this.circuitOpenUntilMs - nowMs, signal);
        if (!this.running || signal.aborted) break;
      }

      const job = this.store.claimNextOutboxJob();
      if (!job) {
        await this.waitForNextPoll(signal);
        continue;
      }

      const acquired = await this.rateLimiter.acquire(signal);
      if (!acquired || !this.running || signal.aborted) {
        // Worker is stopping cleanly: release job back to retry immediately without counting an attempt.
        this.store.markOutboxRetry(job.id, 'Worker stopped before dispatch', new Date(), new Date(), false);
        break;
      }

      await this.dispatchJob(job, signal);
    }
  }

  private async dispatchJob(job: OutboxJob, signal: AbortSignal): Promise<void> {
    this.stats.processed += 1;

    // Look up latest sfId in case an earlier insert populated it before claim.
    const latestRec = this.store.getRecord(job.entityType, job.entityId);
    const effectiveSfId = job.sfId ?? latestRec?.sfId ?? null;
    const sobject = sobjectPathFor(job.entityType);

    const isInsert = job.op === 'insert' || effectiveSfId === null;
    const endpoint = isInsert
      ? `${this.salesforceBaseUrl}/services/data/v60.0/sobjects/${sobject}`
      : `${this.salesforceBaseUrl}/services/data/v60.0/sobjects/${sobject}/${effectiveSfId}`;
    const method = isInsert ? 'POST' : 'PATCH';

    try {
      const resp = await fetch(endpoint, {
        method,
        headers: {
          'Content-Type': 'application/json',
          'x-sf-actor': this.integrationUserId,
          'x-sync-nonce': job.syncNonce,
        },
        body: JSON.stringify({
          ...job.changedFields,
          Portal_Sync_Nonce__c: job.syncNonce,
        }),
        signal,
      });

      if (resp.ok) {
        const data = (await resp.json()) as { id?: string; systemModstamp?: string };
        this.updateClockOffset(data.systemModstamp ?? null, false);
        this.consecutiveOutageFailures = 0;
        this.circuitOpenUntilMs = 0;
        this.rateLimiter.recoverRate();

        this.store.markOutboxDone(job.id, {
          sfId: data.id,
          sfModstamp: data.systemModstamp,
          syncNonce: job.syncNonce,
        });
        this.stats.succeeded += 1;
        return;
      }

      this.updateClockOffset(resp.headers.get('date'), true);

      const errorText = await resp.text();

      if (resp.status === 429) {
        this.stats.rateLimited += 1;
        this.stats.retried += 1;
        this.rateLimiter.throttleDown();

        const backoffMs = this.computeBackoffMs(job.attempts, resp.headers.get('retry-after'));
        this.store.markOutboxRetry(
          job.id,
          `HTTP 429: ${errorText}`,
          new Date(Date.now() + backoffMs),
        );
        return;
      }

      if (resp.status >= 500) {
        this.handleOutageFailure(job, `HTTP ${resp.status}: ${errorText}`);
        return;
      }

      // Permanent 4xx validation / schema error -> dead letter (never infinite retry).
      this.store.markOutboxDeadLetter(job.id, `HTTP ${resp.status}: ${errorText}`);
      this.stats.deadLettered += 1;
    } catch (err: unknown) {
      if (signal.aborted) {
        // Stopped mid-request: preserve job cleanly on disk for next startup.
        this.store.markOutboxRetry(job.id, 'Worker stopped during request', new Date(), new Date(), false);
        return;
      }
      const msg = err instanceof Error ? err.message : String(err);
      this.handleOutageFailure(job, `Network error: ${msg}`);
    }
  }

  private handleOutageFailure(job: OutboxJob, errorMsg: string): void {
    this.stats.outageErrors += 1;
    this.stats.retried += 1;
    this.consecutiveOutageFailures += 1;

    if (this.consecutiveOutageFailures >= this.circuitBreakerThreshold) {
      this.circuitOpenUntilMs = Date.now() + this.circuitCooldownMs;
    }

    const backoffMs = this.computeBackoffMs(job.attempts);
    this.store.markOutboxRetry(job.id, errorMsg, new Date(Date.now() + backoffMs));
  }

  /**
   * Waits until there are no `pending`, `retry`, or `in_flight` jobs remaining in the outbox.
   * Useful for deterministic demos and tests.
   */
  public async drain(timeoutMs = 15_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const active = this.store
        .getOutboxJobs()
        .filter((j) => j.status === 'pending' || j.status === 'retry' || j.status === 'in_flight');
      if (active.length === 0) {
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    throw new Error(`SyncWorker.drain() timed out after ${timeoutMs}ms`);
  }

  /**
   * Catch-up poller for recovering missed Salesforce webhooks after an outage.
   * Queries `queryAll` since the persisted watermark (minus overlapMs) and feeds
   * records through WebhookHandler with `source: 'catchup_poll'`.
   */
  public async catchUp(
    entityType: EntityType,
    opts?: { overlapMs?: number | undefined },
  ): Promise<{ fetched: number; applied: number; skipped: number }> {
    if (!this.webhookHandler) {
      throw new Error('SyncWorker.catchUp() requires webhookHandler option');
    }

    const overlapMs = opts?.overlapMs ?? 5 * 60_000;
    const watermark = this.store.getWatermark(entityType);
    const sinceIso = watermark
      ? new Date(Date.parse(watermark.lastPolledModstamp) - overlapMs).toISOString()
      : new Date(0).toISOString();

    const url = new URL(`${this.salesforceBaseUrl}/services/data/v60.0/queryAll`);
    url.searchParams.set('since', sinceIso);
    url.searchParams.set('entityType', entityType);

    const signal = this.abortController?.signal;
    const acquired = await this.rateLimiter.acquire(signal);
    if (!acquired) {
      throw new Error('Catch-up poll aborted while waiting for rate limiter token');
    }

    const resp = await fetch(url, {
      method: 'GET',
      ...(signal ? { signal } : {}),
    });
    this.updateClockOffset(resp.headers.get('date'), true);
    if (resp.status === 429) {
      this.rateLimiter.throttleDown();
      throw new Error('Catch-up poll rate-limited (HTTP 429)');
    }
    if (!resp.ok) {
      throw new Error(`Catch-up poll failed with HTTP ${resp.status}`);
    }

    const data = (await resp.json()) as SfQueryAllResponse;
    let applied = 0;
    let skipped = 0;
    let highestModstamp = watermark?.lastPolledModstamp ?? sinceIso;

    for (const sfRec of data.records) {
      const payload: WebhookPayload = {
        eventId: `poll-${sfRec.sfId}-${sfRec.systemModstamp}`,
        entityType: sfRec.entityType,
        sfId: sfRec.sfId,
        occurredAt: sfRec.systemModstamp,
        actorId: sfRec.lastModifiedById,
        changedFields: sfRec.fields,
        isFullRecord: true,
        ...(sfRec.syncNonce !== null ? { syncNonce: sfRec.syncNonce } : {}),
        ...(sfRec.isDeleted ? { isDeleted: true } : {}),
      };

      const res = this.webhookHandler.handleEvent(payload, { source: 'catchup_poll' });
      if (res.status === 'applied') {
        applied += 1;
      } else {
        skipped += 1;
      }

      if (Date.parse(sfRec.systemModstamp) > Date.parse(highestModstamp)) {
        highestModstamp = sfRec.systemModstamp;
      }
    }

    const nowIso = new Date().toISOString();
    this.store.transact((draft) => {
      draft.watermarks[entityType] = {
        entityType,
        lastPolledModstamp: highestModstamp,
        lastVerifiedAt: nowIso,
      };
    });

    return { fetched: data.records.length, applied, skipped };
  }
}
