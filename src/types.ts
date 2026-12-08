export type EntityType = 'customer' | 'contact';

export type FieldSource = 'portal' | 'salesforce' | 'catchup_poll';

export type FieldValue = string | number | boolean | null;

export interface FieldMeta {
  /** UTC ISO-8601 timestamp (in normalized local clock) of the winning edit to this field. */
  ts: string;
  src: FieldSource;
}

export interface SyncRecord {
  id: string;
  entityType: EntityType;
  sfId: string | null;
  customerId?: string | undefined;
  fields: Record<string, FieldValue>;
  /** Optimistic concurrency lock for portal edits. */
  version: number;
  /** Per-field LWW metadata so concurrent edits to different fields both survive. */
  fieldMeta: Record<string, FieldMeta>;
  /** Highest raw Salesforce SystemModstamp observed for this record. */
  sfModstamp: string | null;
  /** Nonce of the most recent outbound PATCH pushed to Salesforce (echo correlation). */
  lastOutboundNonce: string | null;
  isDeleted: boolean;
  createdAt: string;
  updatedAt: string;
}

export type AuditApplyReason =
  | 'applied'
  | 'stale_out_of_order'
  | 'echo_ignored'
  | 'conflict_portal_won'
  | 'conflict_sf_won';

export interface AuditFieldDelta {
  oldValue: FieldValue | undefined;
  newValue: FieldValue;
  applied: boolean;
  reason: AuditApplyReason;
  conflictWithinSkewWindow?: boolean | undefined;
}

export interface AuditEntry {
  id: string;
  entityType: EntityType;
  entityId: string;
  sfId: string | null;
  source: FieldSource;
  actorId: string;
  correlationId: string | null;
  occurredAt: string;
  recordedAt: string;
  changedFields: Record<string, AuditFieldDelta>;
}

export interface WebhookPayload {
  eventId: string;
  entityType: EntityType;
  sfId: string;
  /** Raw Salesforce SystemModstamp (UTC ISO-8601). */
  occurredAt: string;
  actorId: string;
  changedFields: Record<string, FieldValue>;
  /** Set true if Salesforce sends the full record snapshot instead of a delta. */
  isFullRecord?: boolean | undefined;
  syncNonce?: string | undefined;
  isDeleted?: boolean | undefined;
}

export interface WebhookDedupEntry {
  eventId: string;
  entityType: EntityType;
  sfId: string;
  sfModstamp: string;
  receivedAt: string;
}

export type OutboxStatus = 'pending' | 'in_flight' | 'retry' | 'done' | 'dead_letter';

export type OutboxOp = 'insert' | 'update' | 'delete';

export interface OutboxJob {
  id: string;
  seq: number;
  entityType: EntityType;
  entityId: string;
  sfId: string | null;
  op: OutboxOp;
  changedFields: Record<string, FieldValue>;
  fieldTimestamps: Record<string, string>;
  syncNonce: string;
  status: OutboxStatus;
  attempts: number;
  nextAttemptAt: string;
  lockedAt: string | null;
  lastError: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface SyncWatermark {
  entityType: EntityType;
  lastPolledModstamp: string;
  lastVerifiedAt: string;
}

export interface DbState {
  nextOutboxSeq: number;
  /** Keyed by `${entityType}:${id}` */
  records: Record<string, SyncRecord>;
  /** Keyed by `eventId` */
  processedEventIds: Record<string, WebhookDedupEntry>;
  outbox: OutboxJob[];
  auditLogs: AuditEntry[];
  watermarks: Partial<Record<EntityType, SyncWatermark>>;
  /** Estimated `postgres_now - sf_server_time` in ms for clock-skew normalization. */
  sfClockOffsetMs: number;
}

export interface PortalSaveInput {
  entityType: EntityType;
  id: string;
  actorId: string;
  updates: Record<string, FieldValue>;
  /** Optional optimistic lock check; if provided and mismatched, throws OptimisticLockError. */
  expectedVersion?: number | undefined;
  customerId?: string | undefined;
  /** Override current wall clock (useful for deterministic demos/tests). */
  now?: Date | undefined;
}

export interface PortalSaveResult {
  record: SyncRecord;
  outboxJob: OutboxJob | null;
  auditEntry: AuditEntry | null;
}
