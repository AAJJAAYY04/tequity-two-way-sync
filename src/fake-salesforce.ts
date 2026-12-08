import crypto from 'node:crypto';
import http from 'node:http';
import type { EntityType, FieldValue, WebhookPayload } from './types.js';

export interface FakeSalesforceRecord {
  sfId: string;
  entityType: EntityType;
  fields: Record<string, FieldValue>;
  systemModstamp: string;
  lastModifiedById: string;
  syncNonce: string | null;
  isDeleted: boolean;
}

export interface FakeSalesforceOptions {
  port?: number | undefined;
  rateLimitPerSec?: number | undefined;
  webhookUrl?: string | null | undefined;
  webhookSecret?: string | undefined;
  integrationUserId?: string | undefined;
  /** Simulated SF clock skew relative to local clock in ms (positive = SF ahead). */
  clockSkewMs?: number | undefined;
  /** Optional delay before emitting webhook echo (ms). */
  webhookDelayMs?: number | undefined;
  /** If true, echo webhooks include the full record fields instead of only changedFields. */
  echoFullRecord?: boolean | undefined;
}

function sobjectToEntityType(sobject: string): EntityType | null {
  const normalized = sobject.toLowerCase();
  if (normalized === 'account' || normalized === 'customer' || normalized === 'customers') {
    return 'customer';
  }
  if (normalized === 'contact' || normalized === 'contacts') {
    return 'contact';
  }
  return null;
}

function generateSfId(entityType: EntityType): string {
  const prefix = entityType === 'customer' ? '001' : '003';
  const suffix = crypto.randomBytes(8).toString('hex').slice(0, 15).toUpperCase();
  return `${prefix}${suffix}`;
}

async function readJsonBody(req: http.IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
  }
  const raw = Buffer.concat(chunks).toString('utf8').trim();
  if (raw.length === 0) {
    return {};
  }
  const parsed: unknown = JSON.parse(raw);
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new Error('Request body must be a JSON object');
  }
  return parsed as Record<string, unknown>;
}

export class FakeSalesforceServer {
  private readonly requestedPort: number;
  private rateLimitPerSec: number;
  private webhookUrl: string | null;
  private readonly webhookSecret: string | undefined;
  private readonly integrationUserId: string;
  private clockSkewMs: number;
  private readonly webhookDelayMs: number;
  private echoFullRecord: boolean;

  private outage = false;
  private server: http.Server | null = null;
  private actualPort = 0;
  private requestTimestampsMs: number[] = [];
  private totalRequests = 0;
  private totalRateLimited = 0;
  private readonly records = new Map<string, FakeSalesforceRecord>();
  private readonly pendingWebhooks = new Set<Promise<void>>();
  public readonly webhookDeliveryErrors: string[] = [];

  constructor(options: FakeSalesforceOptions = {}) {
    this.requestedPort = options.port ?? 0;
    this.rateLimitPerSec = options.rateLimitPerSec ?? 5;
    this.webhookUrl = options.webhookUrl ?? null;
    this.webhookSecret = options.webhookSecret;
    this.integrationUserId = options.integrationUserId ?? 'sf-integration-user';
    this.clockSkewMs = options.clockSkewMs ?? 0;
    this.webhookDelayMs = options.webhookDelayMs ?? 10;
    this.echoFullRecord = options.echoFullRecord ?? false;
  }

  public get baseUrl(): string {
    if (!this.server || this.actualPort === 0) {
      throw new Error('FakeSalesforceServer is not started');
    }
    return `http://127.0.0.1:${this.actualPort}`;
  }

  public setOutage(enabled: boolean): void {
    this.outage = enabled;
  }

  public isInOutage(): boolean {
    return this.outage;
  }

  public setRateLimit(reqPerSec: number): void {
    this.rateLimitPerSec = Math.max(1, reqPerSec);
  }

  public setWebhookUrl(url: string | null): void {
    this.webhookUrl = url;
  }

  public setClockSkewMs(ms: number): void {
    this.clockSkewMs = ms;
  }

  public setEchoFullRecord(enabled: boolean): void {
    this.echoFullRecord = enabled;
  }

  public getStats(): { totalRequests: number; totalRateLimited: number; recordCount: number } {
    return {
      totalRequests: this.totalRequests,
      totalRateLimited: this.totalRateLimited,
      recordCount: this.records.size,
    };
  }

  public getRecord(sfId: string): FakeSalesforceRecord | undefined {
    const rec = this.records.get(sfId);
    return rec ? structuredClone(rec) : undefined;
  }

  public getAllRecords(): FakeSalesforceRecord[] {
    return Array.from(this.records.values(), (rec) => structuredClone(rec));
  }

  public reset(): void {
    this.records.clear();
    this.requestTimestampsMs = [];
    this.totalRequests = 0;
    this.totalRateLimited = 0;
    this.outage = false;
    this.webhookDeliveryErrors.length = 0;
  }

  private nowSfIso(overrideIso?: string): string {
    if (overrideIso) {
      return overrideIso;
    }
    return new Date(Date.now() + this.clockSkewMs).toISOString();
  }

  private sendJson(
    res: http.ServerResponse,
    statusCode: number,
    body: unknown,
    extraHeaders?: Record<string, string>,
  ): void {
    res.statusCode = statusCode;
    res.setHeader('Content-Type', 'application/json');
    res.setHeader('Date', new Date(Date.now() + this.clockSkewMs).toUTCString());
    if (extraHeaders) {
      for (const [k, v] of Object.entries(extraHeaders)) {
        res.setHeader(k, v);
      }
    }
    res.end(JSON.stringify(body));
  }

  private checkRateLimit(): boolean {
    const now = Date.now();
    this.requestTimestampsMs = this.requestTimestampsMs.filter((ts) => now - ts < 1_000);
    if (this.requestTimestampsMs.length >= this.rateLimitPerSec) {
      this.totalRateLimited += 1;
      return false;
    }
    this.requestTimestampsMs.push(now);
    return true;
  }

  private buildWebhookPayload(
    record: FakeSalesforceRecord,
    changedFields: Record<string, FieldValue>,
    isFullRecord: boolean,
  ): WebhookPayload {
    return {
      eventId: `sf-evt-${crypto.randomUUID()}`,
      entityType: record.entityType,
      sfId: record.sfId,
      occurredAt: record.systemModstamp,
      actorId: record.lastModifiedById,
      changedFields: isFullRecord ? structuredClone(record.fields) : structuredClone(changedFields),
      isFullRecord,
      ...(record.syncNonce !== null ? { syncNonce: record.syncNonce } : {}),
      ...(record.isDeleted ? { isDeleted: true } : {}),
    };
  }

  private scheduleWebhook(payload: WebhookPayload): void {
    if (!this.webhookUrl || this.outage) {
      return;
    }
    const targetUrl = this.webhookUrl;

    const job = (async () => {
      if (this.webhookDelayMs > 0) {
        await new Promise((resolve) => setTimeout(resolve, this.webhookDelayMs));
      }
      if (this.outage) {
        return;
      }

      const headers: Record<string, string> = {
        'Content-Type': 'application/json',
      };
      if (this.webhookSecret) {
        headers['x-sf-signature'] = crypto
          .createHmac('sha256', this.webhookSecret)
          .update(JSON.stringify(payload))
          .digest('hex');
      }

      const resp = await fetch(targetUrl, {
        method: 'POST',
        headers,
        body: JSON.stringify(payload),
      });
      if (!resp.ok) {
        this.webhookDeliveryErrors.push(`Webhook POST ${targetUrl} returned HTTP ${resp.status}`);
      }
    })()
      .catch((err: unknown) => {
        const msg = err instanceof Error ? err.message : String(err);
        this.webhookDeliveryErrors.push(`Webhook POST failed: ${msg}`);
      })
      .finally(() => {
        this.pendingWebhooks.delete(job);
      });

    this.pendingWebhooks.add(job);
  }

  public async waitForPendingWebhooks(): Promise<void> {
    while (this.pendingWebhooks.size > 0) {
      await Promise.allSettled(Array.from(this.pendingWebhooks));
    }
  }

  /**
   * Simulates a direct Salesforce user/automation edit (bypassing REST rate limits).
   * Useful for testing concurrent conflicts, out-of-order webhooks, and outage catch-up.
   */
  public simulateSalesforceEdit(params: {
    entityType: EntityType;
    sfId?: string | undefined;
    fields: Record<string, FieldValue>;
    actorId?: string | undefined;
    occurredAt?: string | undefined;
    isFullRecord?: boolean | undefined;
    isDeleted?: boolean | undefined;
    emitWebhook?: boolean | undefined;
  }): { record: FakeSalesforceRecord; webhookPayload: WebhookPayload } {
    const sfId = params.sfId ?? generateSfId(params.entityType);
    const existing = this.records.get(sfId);
    const systemModstamp = this.nowSfIso(params.occurredAt);

    const record: FakeSalesforceRecord = existing
      ? {
          ...existing,
          fields: { ...existing.fields, ...params.fields },
          systemModstamp,
          lastModifiedById: params.actorId ?? 'sf-human-user',
          syncNonce: null,
          isDeleted: params.isDeleted ?? existing.isDeleted,
        }
      : {
          sfId,
          entityType: params.entityType,
          fields: { ...params.fields },
          systemModstamp,
          lastModifiedById: params.actorId ?? 'sf-human-user',
          syncNonce: null,
          isDeleted: params.isDeleted ?? false,
        };

    this.records.set(sfId, record);

    const webhookPayload = this.buildWebhookPayload(
      record,
      params.fields,
      params.isFullRecord ?? this.echoFullRecord,
    );

    if (params.emitWebhook !== false && !this.outage) {
      this.scheduleWebhook(webhookPayload);
    }

    return {
      record: structuredClone(record),
      webhookPayload,
    };
  }

  private async handleRequest(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    this.totalRequests += 1;

    if (this.outage) {
      this.sendJson(res, 503, [
        {
          errorCode: 'SERVICE_UNAVAILABLE',
          message: 'Salesforce is currently unavailable (simulated outage)',
        },
      ]);
      return;
    }

    if (!this.checkRateLimit()) {
      this.sendJson(
        res,
        429,
        [
          {
            errorCode: 'REQUEST_LIMIT_EXCEEDED',
            message: `Rate limit of ${this.rateLimitPerSec} req/sec exceeded`,
          },
        ],
        { 'Retry-After': '1' },
      );
      return;
    }

    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const method = (req.method ?? 'GET').toUpperCase();

    // GET /services/data/v60.0/queryAll?since=<iso>&entityType=<type>
    if (method === 'GET' && url.pathname === '/services/data/v60.0/queryAll') {
      const sinceParam = url.searchParams.get('since');
      const entityFilter = url.searchParams.get('entityType') as EntityType | null;
      const sinceMs = sinceParam ? Date.parse(sinceParam) : -Infinity;

      const matched = Array.from(this.records.values())
        .filter((rec) => {
          if (entityFilter && rec.entityType !== entityFilter) return false;
          return Date.parse(rec.systemModstamp) >= sinceMs;
        })
        .sort((a, b) => Date.parse(a.systemModstamp) - Date.parse(b.systemModstamp))
        .map((rec) => structuredClone(rec));

      this.sendJson(res, 200, {
        totalSize: matched.length,
        done: true,
        records: matched,
      });
      return;
    }

    // Match /services/data/v60.0/sobjects/:sobject[/:sfId]
    const sobjectMatch = /^\/services\/data\/v\d+\.\d+\/sobjects\/([^/]+)(?:\/([^/]+))?$/.exec(
      url.pathname,
    );
    if (!sobjectMatch) {
      this.sendJson(res, 404, [{ errorCode: 'NOT_FOUND', message: `Unknown path: ${url.pathname}` }]);
      return;
    }

    const sobject = sobjectMatch[1] ?? '';
    const sfIdParam = sobjectMatch[2];
    const entityType = sobjectToEntityType(sobject);
    if (!entityType) {
      this.sendJson(res, 404, [{ errorCode: 'NOT_FOUND', message: `Unknown sObject: ${sobject}` }]);
      return;
    }

    // GET single record
    if (method === 'GET' && sfIdParam) {
      const existing = this.records.get(sfIdParam);
      if (!existing || existing.entityType !== entityType) {
        this.sendJson(res, 404, [{ errorCode: 'NOT_FOUND', message: 'Record not found' }]);
        return;
      }
      this.sendJson(res, 200, existing);
      return;
    }

    // POST create record
    if (method === 'POST' && !sfIdParam) {
      const body = await readJsonBody(req);
      const actorHeader = req.headers['x-sf-actor'];
      const actorId = typeof actorHeader === 'string' && actorHeader ? actorHeader : this.integrationUserId;

      const rawFields =
        typeof body.fields === 'object' && body.fields !== null && !Array.isArray(body.fields)
          ? (body.fields as Record<string, FieldValue>)
          : (body as Record<string, FieldValue>);

      const syncNonce =
        typeof body.Portal_Sync_Nonce__c === 'string'
          ? body.Portal_Sync_Nonce__c
          : typeof req.headers['x-sync-nonce'] === 'string'
            ? req.headers['x-sync-nonce']
            : null;

      // Clean non-domain metadata if passed at top level
      const fields: Record<string, FieldValue> = {};
      for (const [k, v] of Object.entries(rawFields)) {
        if (k === 'Portal_Sync_Nonce__c') continue;
        fields[k] = v;
      }

      if (fields.status === 'INVALID' || fields.email === 'invalid') {
        this.sendJson(res, 400, [
          {
            errorCode: 'FIELD_CUSTOM_VALIDATION_EXCEPTION',
            message: 'Validation rule rejected invalid field value',
          },
        ]);
        return;
      }

      const sfId = generateSfId(entityType);
      const systemModstamp = this.nowSfIso();
      const record: FakeSalesforceRecord = {
        sfId,
        entityType,
        fields,
        systemModstamp,
        lastModifiedById: actorId,
        syncNonce,
        isDeleted: false,
      };
      this.records.set(sfId, record);

      const payload = this.buildWebhookPayload(record, fields, this.echoFullRecord);
      this.scheduleWebhook(payload);

      this.sendJson(res, 201, {
        id: sfId,
        success: true,
        errors: [],
        systemModstamp,
      });
      return;
    }

    // PATCH update record
    if (method === 'PATCH' && sfIdParam) {
      const existing = this.records.get(sfIdParam);
      if (!existing || existing.entityType !== entityType) {
        this.sendJson(res, 404, [{ errorCode: 'NOT_FOUND', message: 'Record not found' }]);
        return;
      }

      const body = await readJsonBody(req);
      const actorHeader = req.headers['x-sf-actor'];
      const actorId = typeof actorHeader === 'string' && actorHeader ? actorHeader : this.integrationUserId;

      const rawFields =
        typeof body.fields === 'object' && body.fields !== null && !Array.isArray(body.fields)
          ? (body.fields as Record<string, FieldValue>)
          : (body as Record<string, FieldValue>);

      const syncNonce =
        typeof body.Portal_Sync_Nonce__c === 'string'
          ? body.Portal_Sync_Nonce__c
          : typeof req.headers['x-sync-nonce'] === 'string'
            ? req.headers['x-sync-nonce']
            : null;

      const changedFields: Record<string, FieldValue> = {};
      for (const [k, v] of Object.entries(rawFields)) {
        if (k === 'Portal_Sync_Nonce__c') continue;
        changedFields[k] = v;
      }

      if (changedFields.status === 'INVALID' || changedFields.email === 'invalid') {
        this.sendJson(res, 400, [
          {
            errorCode: 'FIELD_CUSTOM_VALIDATION_EXCEPTION',
            message: 'Validation rule rejected invalid field value',
          },
        ]);
        return;
      }

      const systemModstamp = this.nowSfIso();
      existing.fields = { ...existing.fields, ...changedFields };
      existing.systemModstamp = systemModstamp;
      existing.lastModifiedById = actorId;
      existing.syncNonce = syncNonce;

      const payload = this.buildWebhookPayload(existing, changedFields, this.echoFullRecord);
      this.scheduleWebhook(payload);

      this.sendJson(res, 200, {
        id: existing.sfId,
        success: true,
        errors: [],
        systemModstamp,
      });
      return;
    }

    this.sendJson(res, 405, [{ errorCode: 'METHOD_NOT_ALLOWED', message: `Unsupported ${method}` }]);
  }

  public async start(): Promise<{ port: number; baseUrl: string }> {
    if (this.server) {
      return { port: this.actualPort, baseUrl: this.baseUrl };
    }

    this.server = http.createServer((req, res) => {
      void this.handleRequest(req, res).catch((err: unknown) => {
        const message = err instanceof Error ? err.message : String(err);
        if (!res.headersSent) {
          this.sendJson(res, 400, [{ errorCode: 'BAD_REQUEST', message }]);
        }
      });
    });

    await new Promise<void>((resolve, reject) => {
      const srv = this.server;
      if (!srv) return reject(new Error('Server not initialized'));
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

    return { port: this.actualPort, baseUrl: this.baseUrl };
  }

  public async stop(): Promise<void> {
    await this.waitForPendingWebhooks();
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
