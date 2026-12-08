import crypto from 'node:crypto';
import http from 'node:http';
import { JsonStore, recordKey } from './store.js';
import type {
  AuditEntry,
  AuditFieldDelta,
  EntityType,
  FieldSource,
  FieldValue,
  SyncRecord,
  WebhookPayload,
} from './types.js';

export interface WebhookHandlerOptions {
  store: JsonStore;
  /** Optional shared secret for HMAC-SHA256 verification (`x-sf-signature`). */
  webhookSecret?: string | undefined;
  /** Optional telemetry/fast-path hint; never relied on alone for loop prevention. */
  integrationUserId?: string | undefined;
  /** Ambiguity window (ms) for flagging simultaneous edits under clock skew. Default: 3000ms. */
  skewWindowMs?: number | undefined;
  /** Port for the optional HTTP webhook server (0 = ephemeral). */
  port?: number | undefined;
}

export type WebhookProcessStatus =
  | 'applied'
  | 'duplicate'
  | 'echo_ignored'
  | 'stale_out_of_order';

export interface WebhookProcessResult {
  status: WebhookProcessStatus;
  eventId: string;
  record: SyncRecord | null;
  appliedFields: string[];
  skippedFields: string[];
  auditEntry: AuditEntry | null;
}

function maxIso(a: string | null | undefined, b: string | null | undefined): string | null {
  if (!a) return b ?? null;
  if (!b) return a;
  return Date.parse(a) >= Date.parse(b) ? a : b;
}

function findRecordBySfIdInDraft(
  records: Record<string, SyncRecord>,
  entityType: EntityType,
  sfId: string,
): { key: string; record: SyncRecord } | null {
  for (const [key, rec] of Object.entries(records)) {
    if (rec.entityType === entityType && rec.sfId === sfId) {
      return { key, record: rec };
    }
  }
  return null;
}

async function readRawBody(req: http.IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
  }
  return Buffer.concat(chunks).toString('utf8');
}

function isValidWebhookPayload(body: unknown): body is WebhookPayload {
  if (typeof body !== 'object' || body === null || Array.isArray(body)) return false;
  const obj = body as Record<string, unknown>;
  if (typeof obj.eventId !== 'string' || obj.eventId.length === 0) return false;
  if (obj.entityType !== 'customer' && obj.entityType !== 'contact') return false;
  if (typeof obj.sfId !== 'string' || obj.sfId.length === 0) return false;
  if (typeof obj.occurredAt !== 'string' || Number.isNaN(Date.parse(obj.occurredAt))) return false;
  if (typeof obj.actorId !== 'string' || obj.actorId.length === 0) return false;
  if (
    typeof obj.changedFields !== 'object' ||
    obj.changedFields === null ||
    Array.isArray(obj.changedFields)
  ) {
    return false;
  }
  return true;
}

export class WebhookHandler {
  private readonly store: JsonStore;
  private readonly webhookSecret: string | undefined;
  private readonly integrationUserId: string;
  private readonly skewWindowMs: number;
  private readonly requestedPort: number;

  private server: http.Server | null = null;
  private actualPort = 0;

  constructor(options: WebhookHandlerOptions) {
    this.store = options.store;
    this.webhookSecret = options.webhookSecret;
    this.integrationUserId = options.integrationUserId ?? 'sf-integration-user';
    this.skewWindowMs = options.skewWindowMs ?? 3_000;
    this.requestedPort = options.port ?? 0;
  }

  public get webhookUrl(): string {
    if (!this.server || this.actualPort === 0) {
      throw new Error('WebhookHandler HTTP server is not started');
    }
    return `http://127.0.0.1:${this.actualPort}/webhooks/salesforce`;
  }

  /**
   * Verifies HMAC-SHA256 signature if `webhookSecret` is configured.
   */
  public verifySignature(rawBody: string, signatureHeader: string | undefined): boolean {
    if (!this.webhookSecret) return true;
    if (!signatureHeader) return false;

    const expected = crypto
      .createHmac('sha256', this.webhookSecret)
      .update(rawBody)
      .digest('hex');

    const a = Buffer.from(expected, 'utf8');
    const b = Buffer.from(signatureHeader, 'utf8');
    if (a.length !== b.length) return false;
    return crypto.timingSafeEqual(a, b);
  }

  /**
   * Processes an inbound Salesforce change (from a webhook or catch-up poll)
   * inside one atomic transaction. Never writes to `sync_outbox` (structural loop firewall).
   */
  public handleEvent(
    payload: WebhookPayload,
    opts?: { source?: FieldSource | undefined; now?: Date | undefined },
  ): WebhookProcessResult {
    const source: FieldSource = opts?.source ?? 'salesforce';
    const nowIso = (opts?.now ?? new Date()).toISOString();

    return this.store.transact((draft) => {
      // 1. Deduplicate by eventId (skipped only for catchup_poll synthetic sweeps if desired,
      //    though unique eventIds per event still dedup safely).
      if (Object.hasOwn(draft.processedEventIds, payload.eventId)) {
        const existingMatch = findRecordBySfIdInDraft(draft.records, payload.entityType, payload.sfId);
        return {
          status: 'duplicate',
          eventId: payload.eventId,
          record: existingMatch ? structuredClone(existingMatch.record) : null,
          appliedFields: [],
          skippedFields: [],
          auditEntry: null,
        };
      }

      draft.processedEventIds[payload.eventId] = {
        eventId: payload.eventId,
        entityType: payload.entityType,
        sfId: payload.sfId,
        sfModstamp: payload.occurredAt,
        receivedAt: nowIso,
      };

      // 2. Load or initialize local record
      const found = findRecordBySfIdInDraft(draft.records, payload.entityType, payload.sfId);
      const isNewRecord = found === null;
      const key = found ? found.key : recordKey(payload.entityType, payload.sfId);

      const record: SyncRecord = found
        ? found.record
        : {
            id: payload.sfId,
            entityType: payload.entityType,
            sfId: payload.sfId,
            fields: {},
            version: 0,
            fieldMeta: {},
            sfModstamp: null,
            lastOutboundNonce: null,
            isDeleted: false,
            createdAt: nowIso,
            updatedAt: nowIso,
          };

      // Normalize Salesforce timestamp into local clock domain using calibrated offset.
      const rawSfMs = Date.parse(payload.occurredAt);
      const normalizedSfMs = rawSfMs + draft.sfClockOffsetMs;
      const normalizedSfIso = new Date(normalizedSfMs).toISOString();

      // Primary + fallback echo signals (both independent of `changedBy` alone).
      const nonceMatchesOutbound =
        !isNewRecord &&
        payload.syncNonce !== undefined &&
        record.lastOutboundNonce !== null &&
        payload.syncNonce === record.lastOutboundNonce;
      const actorMatchesIntegration = payload.actorId === this.integrationUserId;

      // For full-record payloads, protect fields that have unsynced portal edits in sync_outbox.
      const activePortalFields = new Set<string>();
      if (payload.isFullRecord && !isNewRecord) {
        for (const job of draft.outbox) {
          if (
            job.entityType === record.entityType &&
            job.entityId === record.id &&
            (job.status === 'pending' || job.status === 'retry' || job.status === 'in_flight')
          ) {
            for (const f of Object.keys(job.changedFields)) {
              activePortalFields.add(f);
            }
          }
        }
      }

      const appliedFields: string[] = [];
      const skippedFields: string[] = [];
      const auditChangedFields: Record<string, AuditFieldDelta> = {};

      for (const [field, incomingValue] of Object.entries(payload.changedFields)) {
        const currentValue = record.fields[field];
        const existingMeta = record.fieldMeta[field];

        // Fallback loop/no-op check: incoming value already matches Postgres state.
        // If it's a new record, always apply initial fields.
        if (!isNewRecord && currentValue === incomingValue) {
          // Even if nonce/actor didn't match, converged values need no mutation or fake audit spam.
          continue;
        }

        // Full-record snapshot guard: do not clobber fields with unsynced portal edits.
        if (payload.isFullRecord && activePortalFields.has(field)) {
          skippedFields.push(field);
          auditChangedFields[field] = {
            oldValue: currentValue,
            newValue: incomingValue,
            applied: false,
            reason: 'conflict_portal_won',
          };
          continue;
        }

        // Per-field timestamp conflict / out-of-order evaluation.
        if (!existingMeta) {
          record.fields[field] = incomingValue;
          record.fieldMeta[field] = { ts: normalizedSfIso, src: source };
          appliedFields.push(field);
          auditChangedFields[field] = {
            oldValue: currentValue,
            newValue: incomingValue,
            applied: true,
            reason: 'applied',
          };
          continue;
        }

        const existingMetaMs = Date.parse(existingMeta.ts);
        const withinSkewWindow = Math.abs(normalizedSfMs - existingMetaMs) <= this.skewWindowMs;

        // Larger timestamp wins; on exact millisecond tie, Salesforce wins deterministically.
        if (normalizedSfMs >= existingMetaMs) {
          const isPortalConflict = existingMeta.src === 'portal';
          record.fields[field] = incomingValue;
          record.fieldMeta[field] = { ts: normalizedSfIso, src: source };
          appliedFields.push(field);
          auditChangedFields[field] = {
            oldValue: currentValue,
            newValue: incomingValue,
            applied: true,
            reason: isPortalConflict ? 'conflict_sf_won' : 'applied',
            ...(isPortalConflict && withinSkewWindow ? { conflictWithinSkewWindow: true } : {}),
          };
        } else {
          // Older occurredAt arrived later (or lost to newer portal edit):
          // Keep newer value intact, log to audit_history without overwriting.
          const isPortalConflict = existingMeta.src === 'portal';
          skippedFields.push(field);
          auditChangedFields[field] = {
            oldValue: currentValue,
            newValue: incomingValue,
            applied: false,
            reason: isPortalConflict ? 'conflict_portal_won' : 'stale_out_of_order',
            ...(isPortalConflict && withinSkewWindow ? { conflictWithinSkewWindow: true } : {}),
          };
        }
      }

      // Soft-delete propagation if flagged and newer (or new record)
      let deletedChanged = false;
      if (payload.isDeleted !== undefined && payload.isDeleted !== record.isDeleted) {
        const recordSfMs = record.sfModstamp ? Date.parse(record.sfModstamp) : -Infinity;
        if (rawSfMs >= recordSfMs) {
          const oldDeleted = record.isDeleted;
          record.isDeleted = payload.isDeleted;
          deletedChanged = true;
          auditChangedFields.isDeleted = {
            oldValue: oldDeleted,
            newValue: payload.isDeleted,
            applied: true,
            reason: 'applied',
          };
        }
      }

      // Pure echo: nonce or actor matched (or all incoming values already matched Postgres)
      // and no field changes or out-of-order entries remain to record.
      if (appliedFields.length === 0 && skippedFields.length === 0 && !deletedChanged && !isNewRecord) {
        // Still advance sfModstamp if our own echo carried a newer SystemModstamp.
        const updatedModstamp = maxIso(record.sfModstamp, payload.occurredAt);
        if (updatedModstamp !== record.sfModstamp) {
          record.sfModstamp = updatedModstamp;
          draft.records[key] = record;
        }
        return {
          status: 'echo_ignored',
          eventId: payload.eventId,
          record: structuredClone(record),
          appliedFields: [],
          skippedFields: [],
          auditEntry: null,
        };
      }

      // Update sfModstamp monotonically (never regress on out-of-order deliveries).
      record.sfModstamp = maxIso(record.sfModstamp, payload.occurredAt);

      if (appliedFields.length > 0 || deletedChanged || isNewRecord) {
        record.version += 1;
        record.updatedAt = nowIso;
        draft.records[key] = record;
      }

      // Always append to immutable audit_history for both applied updates and out-of-order rejections.
      let auditEntry: AuditEntry | null = null;
      if (Object.keys(auditChangedFields).length > 0) {
        auditEntry = {
          id: crypto.randomUUID(),
          entityType: record.entityType,
          entityId: record.id,
          sfId: record.sfId,
          source,
          actorId: payload.actorId,
          correlationId: payload.eventId,
          occurredAt: payload.occurredAt,
          recordedAt: nowIso,
          changedFields: auditChangedFields,
        };
        draft.auditLogs.push(auditEntry);
      }

      const status: WebhookProcessStatus =
        appliedFields.length > 0 || deletedChanged || isNewRecord
          ? 'applied'
          : 'stale_out_of_order';

      return {
        status,
        eventId: payload.eventId,
        record: structuredClone(record),
        appliedFields,
        skippedFields,
        auditEntry: auditEntry ? structuredClone(auditEntry) : null,
      };
    });
  }

  private async handleHttpRequest(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const method = (req.method ?? 'GET').toUpperCase();

    if (method !== 'POST' || url.pathname !== '/webhooks/salesforce') {
      res.statusCode = 404;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ error: 'Not found' }));
      return;
    }

    const rawBody = await readRawBody(req);
    const sigHeader = req.headers['x-sf-signature'];
    const signature = typeof sigHeader === 'string' ? sigHeader : undefined;

    if (!this.verifySignature(rawBody, signature)) {
      res.statusCode = 401;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ error: 'Invalid webhook signature' }));
      return;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(rawBody);
    } catch {
      res.statusCode = 400;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ error: 'Invalid JSON body' }));
      return;
    }

    if (!isValidWebhookPayload(parsed)) {
      res.statusCode = 400;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ error: 'Invalid WebhookPayload shape' }));
      return;
    }

    const result = this.handleEvent(parsed);
    res.statusCode = 200;
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify(result));
  }

  public async start(): Promise<{ port: number; webhookUrl: string }> {
    if (this.server) {
      return { port: this.actualPort, webhookUrl: this.webhookUrl };
    }

    this.server = http.createServer((req, res) => {
      void this.handleHttpRequest(req, res).catch((err: unknown) => {
        const message = err instanceof Error ? err.message : String(err);
        if (!res.headersSent) {
          res.statusCode = 500;
          res.setHeader('Content-Type', 'application/json');
          res.end(JSON.stringify({ error: message }));
        }
      });
    });

    await new Promise<void>((resolve, reject) => {
      const srv = this.server;
      if (!srv) return reject(new Error('Webhook server not initialized'));
      srv.once('error', reject);
      srv.listen(this.requestedPort, '127.0.0.1', () => {
        srv.off('error', reject);
        const addr = srv.address();
        if (addr && typeof addr === 'object') {
          this.actualPort = addr.port;
        }
        resolve();
      });
    });

    return { port: this.actualPort, webhookUrl: this.webhookUrl };
  }

  public async stop(): Promise<void> {
    const srv = this.server;
    if (!srv) return;
    await new Promise<void>((resolve, reject) => {
      srv.close((err) => {
        if (err) reject(err);
        else resolve();
      });
    });
    this.server = null;
    this.actualPort = 0;
  }
}
