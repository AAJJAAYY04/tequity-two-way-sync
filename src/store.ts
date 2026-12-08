import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import type {
  AuditEntry,
  AuditFieldDelta,
  DbState,
  EntityType,
  FieldValue,
  OutboxJob,
  PortalSaveInput,
  PortalSaveResult,
  SyncRecord,
  SyncWatermark,
  WebhookDedupEntry,
} from './types.js';

export class OptimisticLockError extends Error {
  constructor(
    public readonly entityType: EntityType,
    public readonly entityId: string,
    public readonly expectedVersion: number,
    public readonly actualVersion: number,
  ) {
    super(
      `Optimistic lock conflict on ${entityType}:${entityId} (expected v${expectedVersion}, actual v${actualVersion})`,
    );
    this.name = 'OptimisticLockError';
  }
}

export function recordKey(entityType: EntityType, id: string): string {
  return `${entityType}:${id}`;
}

function createEmptyState(): DbState {
  return {
    nextOutboxSeq: 1,
    records: {},
    processedEventIds: {},
    outbox: [],
    auditLogs: [],
    watermarks: {},
    sfClockOffsetMs: 0,
  };
}

function maxIsoTimestamp(a: string | null | undefined, b: string | null | undefined): string | null {
  if (!a) return b ?? null;
  if (!b) return a;
  return Date.parse(a) >= Date.parse(b) ? a : b;
}

/**
 * Computes a causal monotonic portal edit timestamp:
 * GREATEST(now, sfModstamp + offset + 1ms, fieldMeta[field].ts + 1ms)
 */
function computeCausalTimestamp(
  nowMs: number,
  sfModstamp: string | null,
  sfClockOffsetMs: number,
  existingFieldTs: string | undefined,
): string {
  let candidateMs = nowMs;

  if (sfModstamp) {
    const adjustedSfMs = Date.parse(sfModstamp) + sfClockOffsetMs + 1;
    if (adjustedSfMs > candidateMs) {
      candidateMs = adjustedSfMs;
    }
  }

  if (existingFieldTs) {
    const fieldMs = Date.parse(existingFieldTs) + 1;
    if (fieldMs > candidateMs) {
      candidateMs = fieldMs;
    }
  }

  return new Date(candidateMs).toISOString();
}

export class JsonStore {
  public readonly dbPath: string;
  private state: DbState;

  constructor(dbPath = path.resolve(process.cwd(), 'data', 'db.json')) {
    this.dbPath = dbPath;
    this.state = this.loadFromDisk();
  }

  private loadFromDisk(): DbState {
    if (!fs.existsSync(this.dbPath)) {
      return createEmptyState();
    }
    const raw = fs.readFileSync(this.dbPath, 'utf8');
    if (raw.trim().length === 0) {
      return createEmptyState();
    }
    const parsed = JSON.parse(raw) as Partial<DbState>;
    return {
      nextOutboxSeq: parsed.nextOutboxSeq ?? 1,
      records: parsed.records ?? {},
      processedEventIds: parsed.processedEventIds ?? {},
      outbox: parsed.outbox ?? [],
      auditLogs: parsed.auditLogs ?? [],
      watermarks: parsed.watermarks ?? {},
      sfClockOffsetMs: parsed.sfClockOffsetMs ?? 0,
    };
  }

  /** Re-reads state from disk (useful to verify durability across simulated restarts). */
  public reload(): DbState {
    this.state = this.loadFromDisk();
    return this.getSnapshot();
  }

  /** Returns a deep-cloned read-only snapshot of the current database state. */
  public getSnapshot(): DbState {
    return structuredClone(this.state);
  }

  /**
   * Writes state atomically via same-directory temp file + fsync + rename.
   * Ensures a crash mid-write never leaves a half-written db.json.
   */
  private writeAtomically(nextState: DbState): void {
    const dir = path.dirname(this.dbPath);
    fs.mkdirSync(dir, { recursive: true });

    const tmpPath = path.join(
      dir,
      `${path.basename(this.dbPath)}.${process.pid}.${crypto.randomUUID()}.tmp`,
    );
    const payload = JSON.stringify(nextState, null, 2);

    let fd: number | undefined;
    try {
      fd = fs.openSync(tmpPath, 'w');
      fs.writeSync(fd, payload, 0, 'utf8');
      fs.fsyncSync(fd);
      fs.closeSync(fd);
      fd = undefined;

      fs.renameSync(tmpPath, this.dbPath);
    } catch (err) {
      if (fd !== undefined) {
        try {
          fs.closeSync(fd);
        } catch {
          // ignore close error during cleanup
        }
      }
      if (fs.existsSync(tmpPath)) {
        try {
          fs.unlinkSync(tmpPath);
        } catch {
          // ignore temp cleanup error
        }
      }
      throw err;
    }
  }

  /**
   * Executes a mutation inside a single atomic transaction.
   * Reloads latest disk state first so multiple store instances sharing db.json
   * don't clobber each other, and rolls back if `fn` throws.
   */
  public transact<T>(fn: (draft: DbState) => T): T {
    this.state = this.loadFromDisk();
    const draft = structuredClone(this.state);
    const result = fn(draft);
    this.writeAtomically(draft);
    this.state = draft;
    return result;
  }

  /** Resets the store to an empty state on disk (helpful for repeatable demos). */
  public reset(): void {
    const empty = createEmptyState();
    this.writeAtomically(empty);
    this.state = empty;
  }

  public getRecord(entityType: EntityType, id: string): SyncRecord | undefined {
    const rec = this.state.records[recordKey(entityType, id)];
    return rec ? structuredClone(rec) : undefined;
  }

  public getRecordBySfId(entityType: EntityType, sfId: string): SyncRecord | undefined {
    for (const rec of Object.values(this.state.records)) {
      if (rec.entityType === entityType && rec.sfId === sfId) {
        return structuredClone(rec);
      }
    }
    return undefined;
  }

  public hasProcessedEvent(eventId: string): boolean {
    return Object.hasOwn(this.state.processedEventIds, eventId);
  }

  public getProcessedEvent(eventId: string): WebhookDedupEntry | undefined {
    const entry = this.state.processedEventIds[eventId];
    return entry ? structuredClone(entry) : undefined;
  }

  public getAuditLogs(entityType?: EntityType, entityId?: string): AuditEntry[] {
    return structuredClone(
      this.state.auditLogs.filter((entry) => {
        if (entityType && entry.entityType !== entityType) return false;
        if (entityId && entry.entityId !== entityId) return false;
        return true;
      }),
    );
  }

  public getOutboxJobs(status?: OutboxJob['status']): OutboxJob[] {
    return structuredClone(
      status ? this.state.outbox.filter((job) => job.status === status) : this.state.outbox,
    );
  }

  public getWatermark(entityType: EntityType): SyncWatermark | undefined {
    const wm = this.state.watermarks[entityType];
    return wm ? structuredClone(wm) : undefined;
  }

  /**
   * Simulates an atomic portal save:
   * 1. Checks optimistic lock (`expectedVersion`)
   * 2. Diffs changed fields (no-op if unchanged)
   * 3. Assigns causal monotonic per-field timestamps
   * 4. Updates record + appends audit_history + enqueues sync_outbox in one atomic commit
   */
  public portalSave(input: PortalSaveInput): PortalSaveResult {
    const nowDate = input.now ?? new Date();
    const nowMs = nowDate.getTime();
    const nowIso = nowDate.toISOString();

    return this.transact((draft) => {
      const key = recordKey(input.entityType, input.id);
      const existing = draft.records[key];
      const isInsert = existing === undefined;

      if (existing && input.expectedVersion !== undefined && existing.version !== input.expectedVersion) {
        throw new OptimisticLockError(
          input.entityType,
          input.id,
          input.expectedVersion,
          existing.version,
        );
      }

      const record: SyncRecord = existing
        ? existing
        : {
            id: input.id,
            entityType: input.entityType,
            sfId: null,
            ...(input.customerId !== undefined ? { customerId: input.customerId } : {}),
            fields: {},
            version: 0,
            fieldMeta: {},
            sfModstamp: null,
            lastOutboundNonce: null,
            isDeleted: false,
            createdAt: nowIso,
            updatedAt: nowIso,
          };

      const changedFields: Record<string, FieldValue> = {};
      const fieldTimestamps: Record<string, string> = {};
      const auditChangedFields: Record<string, AuditFieldDelta> = {};

      for (const [field, newValue] of Object.entries(input.updates)) {
        const oldValue = record.fields[field];
        if (!isInsert && oldValue === newValue) {
          continue;
        }

        const existingTs = record.fieldMeta[field]?.ts;
        const causalTs = computeCausalTimestamp(
          nowMs,
          record.sfModstamp,
          draft.sfClockOffsetMs,
          existingTs,
        );

        record.fields[field] = newValue;
        record.fieldMeta[field] = { ts: causalTs, src: 'portal' };

        changedFields[field] = newValue;
        fieldTimestamps[field] = causalTs;
        auditChangedFields[field] = {
          oldValue,
          newValue,
          applied: true,
          reason: 'applied',
        };
      }

      if (Object.keys(changedFields).length === 0) {
        return {
          record: structuredClone(record),
          outboxJob: null,
          auditEntry: null,
        };
      }

      record.version += 1;
      record.updatedAt =
        maxIsoTimestamp(record.updatedAt, Object.values(fieldTimestamps).sort().at(-1)) ?? nowIso;

      draft.records[key] = record;

      const syncNonce = crypto.randomUUID();
      const correlationId = `portal-${crypto.randomUUID()}`;

      const auditEntry: AuditEntry = {
        id: crypto.randomUUID(),
        entityType: input.entityType,
        entityId: input.id,
        sfId: record.sfId,
        source: 'portal',
        actorId: input.actorId,
        correlationId,
        occurredAt: nowIso,
        recordedAt: nowIso,
        changedFields: auditChangedFields,
      };
      draft.auditLogs.push(auditEntry);

      const outboxJob: OutboxJob = {
        id: crypto.randomUUID(),
        seq: draft.nextOutboxSeq++,
        entityType: input.entityType,
        entityId: input.id,
        sfId: record.sfId,
        op: isInsert || record.sfId === null ? 'insert' : 'update',
        changedFields,
        fieldTimestamps,
        syncNonce,
        status: 'pending',
        attempts: 0,
        nextAttemptAt: nowIso,
        lockedAt: null,
        lastError: null,
        createdAt: nowIso,
        updatedAt: nowIso,
      };
      draft.outbox.push(outboxJob);

      return {
        record: structuredClone(record),
        outboxJob: structuredClone(outboxJob),
        auditEntry: structuredClone(auditEntry),
      };
    });
  }

  /**
   * Claims the oldest eligible outbox job (`pending` or `retry` with `nextAttemptAt <= now`)
   * for an entity that does not already have an `in_flight` job, preserving per-record order.
   */
  public claimNextOutboxJob(now = new Date()): OutboxJob | null {
    const nowIso = now.toISOString();
    const nowMs = now.getTime();

    return this.transact((draft) => {
      const inFlightEntities = new Set<string>();
      for (const job of draft.outbox) {
        if (job.status === 'in_flight') {
          inFlightEntities.add(recordKey(job.entityType, job.entityId));
        }
      }

      const eligible = draft.outbox
        .filter((job) => {
          if (job.status !== 'pending' && job.status !== 'retry') return false;
          if (Date.parse(job.nextAttemptAt) > nowMs) return false;
          return !inFlightEntities.has(recordKey(job.entityType, job.entityId));
        })
        .sort((a, b) => a.seq - b.seq);

      const nextJob = eligible[0];
      if (!nextJob) {
        return null;
      }

      nextJob.status = 'in_flight';
      nextJob.lockedAt = nowIso;
      nextJob.updatedAt = nowIso;

      return structuredClone(nextJob);
    });
  }

  /** Recovers `in_flight` outbox jobs whose lease expired (e.g., after a worker crash). */
  public reclaimStaleInFlight(leaseTimeoutMs = 120_000, now = new Date()): number {
    const nowMs = now.getTime();
    const nowIso = now.toISOString();

    return this.transact((draft) => {
      let reclaimed = 0;
      for (const job of draft.outbox) {
        if (job.status === 'in_flight' && job.lockedAt !== null) {
          if (nowMs - Date.parse(job.lockedAt) > leaseTimeoutMs) {
            job.status = 'retry';
            job.lockedAt = null;
            job.nextAttemptAt = nowIso;
            job.updatedAt = nowIso;
            reclaimed += 1;
          }
        }
      }
      return reclaimed;
    });
  }

  public markOutboxDone(
    jobId: string,
    opts?: {
      sfId?: string | undefined;
      sfModstamp?: string | undefined;
      syncNonce?: string | undefined;
      now?: Date | undefined;
    },
  ): void {
    const nowIso = (opts?.now ?? new Date()).toISOString();

    this.transact((draft) => {
      const job = draft.outbox.find((j) => j.id === jobId);
      if (!job) return;

      job.status = 'done';
      job.lockedAt = null;
      job.lastError = null;
      job.updatedAt = nowIso;

      const rec = draft.records[recordKey(job.entityType, job.entityId)];
      if (rec) {
        if (opts?.sfId && !rec.sfId) {
          rec.sfId = opts.sfId;
          job.sfId = opts.sfId;
          // Backfill sfId onto any later queued jobs for the same newly inserted record.
          for (const queued of draft.outbox) {
            if (
              queued.entityType === job.entityType &&
              queued.entityId === job.entityId &&
              queued.sfId === null
            ) {
              queued.sfId = opts.sfId;
              if (queued.op === 'insert') {
                queued.op = 'update';
              }
            }
          }
        }
        if (opts?.sfModstamp) {
          rec.sfModstamp = maxIsoTimestamp(rec.sfModstamp, opts.sfModstamp);
        }
        if (opts?.syncNonce) {
          rec.lastOutboundNonce = opts.syncNonce;
        }
        rec.updatedAt = nowIso;
      }
    });
  }

  public markOutboxRetry(
    jobId: string,
    error: string,
    nextAttemptAt: Date,
    now = new Date(),
    incrementAttempts = true,
  ): void {
    const nowIso = now.toISOString();

    this.transact((draft) => {
      const job = draft.outbox.find((j) => j.id === jobId);
      if (!job) return;

      job.status = 'retry';
      if (incrementAttempts) {
        job.attempts += 1;
      }
      job.lockedAt = null;
      job.nextAttemptAt = nextAttemptAt.toISOString();
      job.lastError = error;
      job.updatedAt = nowIso;
    });
  }

  public markOutboxDeadLetter(jobId: string, error: string, now = new Date()): void {
    const nowIso = now.toISOString();

    this.transact((draft) => {
      const job = draft.outbox.find((j) => j.id === jobId);
      if (!job) return;

      job.status = 'dead_letter';
      job.attempts += 1;
      job.lockedAt = null;
      job.lastError = error;
      job.updatedAt = nowIso;
    });
  }
}
