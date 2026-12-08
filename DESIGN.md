# Two-Way Sync Design Document: Salesforce ↔ Operations Portal (Postgres)

**Target Scale:** ~5M `customers` and `contacts` records  
**Traffic Profile:** ~5 edits/sec average (~432k/day), ~20 edits/sec normal peak  
**Salesforce REST Cap:** 100 req/sec (safe worker ceiling: 80 req/sec)  
**Normal Sync SLA:** < 30 seconds end-to-end  

---

## Section 1: Assumptions & Open Questions

### Rate Sanity Check (20 edits/sec peak, 5 avg)
For human-driven edits across 5M records, **5 avg / 20 peak is plausible** (~432k edits/day, ~8.6% of records touched daily) and well under the **100 req/sec** cap. Two caveats must be verified with the Salesforce team:
1. **Batch/automated Salesforce spikes:** A Data Loader run, marketing enrichment job, or Apex trigger can emit hundreds to thousands of webhook events/sec, exceeding 20/sec on the inbound path.
2. **Salesforce 24-hour API quota:** 5 outbound edits/sec equals **432,000 REST calls/day** if dispatched 1-by-1. Depending on Salesforce edition/licenses, the 24-hour call quota may bottleneck before 100 req/sec—verify whether **Composite / SObject Collections API** batching (up to 200 records/call) is needed.

### Core Assumptions & Failure Impact

1. **Edit rates stay near ~5 edits/sec avg, ~20 edits/sec normal peak (bulk SF imports are bounded or separate).**
   - *If it goes the other way:* Bulk Salesforce updates will overwhelm synchronous webhook processing (requiring an external ingestion queue), and high outbound rates will require SObject Collections batching to stay under 100 req/sec and daily API quotas.
2. **Salesforce webhooks deliver only changed fields (`changedFields`), not full record snapshots—or we explicitly handle full snapshots.** *(Open question for SF team)*
   - *If it goes the other way:* If webhooks send **only changed fields**, out-of-order delivery causes partial-update anomalies without per-field versioning; if they send the **whole record**, we must protect active portal edits and diff against prior state so stale unchanged fields don't overwrite newer portal edits.
3. **We can poll Salesforce via REST/SOQL (`SystemModstamp >= watermark`) to catch up after up to a 6-hour outage.** *(Open question: verify `SystemModstamp` indexing, `queryAll` permissions, and query limits)*
   - *If it goes the other way:* If polling is disallowed or hits timeouts over a 6-hour window (~108k+ records at 5/sec), missed webhook updates will be silently lost unless we adopt Salesforce Pub/Sub API replay or Bulk API 2.0 backfills.
4. **Simultaneous edits by two portal users on the same record are resolved in Postgres via optimistic locking (`version`) before sync.**
   - *If it goes the other way:* Concurrent portal saves cause silent last-write-wins clobbering inside Postgres and enqueue out-of-order outbound jobs that can leave Postgres and Salesforce diverged.
5. **Portal edit timestamps and actors are assigned server-side (`NOW()` in UTC + authenticated `user_id`), never trusted from browser clients.**
   - *If it goes the other way:* Client clock drift breaks timestamp comparisons by minutes or hours, and missing/spoofed actor IDs corrupt audit trails.
6. **We can distinguish our own outbound writes from real Salesforce edits (using a structural firewall + value-equality + optional `Portal_Sync_Nonce__c`, with `LastModifiedById` as a hint).** *(Open question: can SF add 1 custom correlation field?)*
   - *If it goes the other way:* Relying on `LastModifiedById` alone fails if Salesforce shares an integration user or runs async automation; hence loop prevention must not depend solely on `actorId`.
7. **Salesforce webhooks are at-least-once, may arrive duplicated or out of order, and enforce a short HTTP timeout (a few seconds).** *(Open question: exact SF mechanism—Apex callout, Outbound Message, or Flow)*
   - *If it goes the other way:* Calling Salesforce synchronously or holding long locks inside the webhook handler causes SF timeouts and retry storms; ingestion must be idempotent and fast.
8. **Deletes and Salesforce record merges (duplicate Account/Contact merges) are either in scope via `queryAll`/`getDeleted` or explicitly excluded.** *(Open question)*
   - *If it goes the other way:* Standard update webhooks miss merges or soft-deletes (`IsDeleted`), leaving orphaned or stale records in Postgres.
9. **Salesforce validation rules, required fields, or record locks can reject valid portal edits (`4xx`).** *(Open question: who owns fixing rejected edits?)*
   - *If it goes the other way:* Retrying permanent `400` validation errors forever blocks the outbound queue; rejected rows must route to `dead_letter` with ops/UI visibility.

---

## Section 2: High-Level Architecture & Process Boundary

### Who Calls Whom

```text
+-------------------+         HTTP (save edit)         +-----------------------+
|   Ops Portal UI   | -------------------------------> |    Portal Backend     |
+-------------------+                                  +-----------------------+
                                                                   |
                                                         1 TX: write domain row
                                                         + insert audit & outbox
                                                                   v
+-------------------+         HTTP POST (webhook)      +-----------------------+
|                   | -------------------------------> |  Webhook Endpoint     |
|                   |                                  |  (verify + TX merge)  |
|    Salesforce     |                                  +-----------------------+
|  (CRM + APIs)     |                                              |
|                   |      REST API (<= 80 req/sec)                v
|                   | <------------------------------- +-----------------------+
|                   |                                  |       Postgres        |
|                   |      Catch-up Poll (post-outage) | - customers/contacts  |
|                   | <------------------------------- | - audit_history       |
+-------------------+                                  | - webhook_dedup       |
                                                       | - sync_outbox         |
                                                       | - sync_watermarks     |
                                                       +-----------------------+
                                                                   ^
                                                                   |
                                                       +-----------------------+
                                                       |  Outbound Sync Worker |
                                                       |  + Catch-up Poller    |
                                                       +-----------------------+
```

### Decision: One Service or Two Separate Processes?

**Decision: Deploy as two separate runtime processes (`webhook-api` and `sync-worker`) built from one shared repository.**

- **Rate-limiting & concurrency mismatch:** `webhook-api` is stateless, latency-sensitive HTTP that autoscales with inbound webhook bursts and replies in `< 200ms`. `sync-worker` enforces a strict global outbound token bucket (`<= 80 req/sec`), per-record ordering, and `429`/`503` backoff via a small, bounded worker pool.
- **Failure & backpressure isolation:** If Salesforce's REST API degrades for hours, outbound retries and queued work in `sync_outbox` will not exhaust connection pools or memory in `webhook-api`. Conversely, inbound webhook spikes will not starve outbound portal edits of the 30s SLA.
- **Operational control:** Operators can pause, drain, or redeploy `sync-worker` independently during incidents without dropping incoming Salesforce webhooks.
- **Why one repo (modular monolith):** Both processes share the exact Postgres schema, TypeScript types, field mappings, and timestamp normalization logic without cross-repo drift.

---

## Section 3: Build Order (Riskiest Subproblems First, No Extra Infra)

At **5 avg / 20 peak edits/sec**, Postgres (`SELECT ... FOR UPDATE SKIP LOCKED`, partial indexes, native range partitioning) handles queuing, deduplication, and immutable history cleanly with **no Kafka, SQS, or Redis**.

1. **Field-Level Merge & Loop-Prevention Engine (Pure Logic First):** Prove per-field timestamp LWW, clock-skew normalization, and multi-layer echo suppression with unit/property tests before wiring HTTP.
2. **Postgres Schema, Partitioning & 5M-Row Backfill Strategy:** Create domain, partitioned audit, dedup, watermark, and outbox tables; benchmark Bulk API 2.0 -> Postgres `COPY` and index build timings at 5M rows.
3. **Transactional Portal Saves + Outbound Sync Worker:** Wire single-TX `portalSave` and the token-bucket worker with per-record serialization, backoff/circuit breaker, and `dead_letter` routing.
4. **Inbound Webhook Endpoint & Idempotent Ingestion:** Verify signatures, dedup via `webhook_dedup`, and apply per-field merges atomically. *(Only introduce an external queue before Postgres if SF bulk jobs exceed ~1,000+ webhooks/sec.)*
5. **Post-Outage Catch-Up Poller & Soft-Delete Handling:** Poll `queryAll` from `sync_watermarks` using the exact same idempotent merge path.
6. **Observability, DLQ Replay & Soak Testing:** Wire alerting thresholds and ops replay tooling for `dead_letter` rows.

---

## Section 4: Postgres Schema & Indexes (5M-Record Ready)

### Key Design Choices
- **Preserving edits to different fields:** Each `customers`/`contacts` row maintains `version` (portal optimistic lock) and `field_meta JSONB` storing per-field `{ "ts": "<ISO-UTC>", "src": "portal|salesforce|catchup_poll" }`. Outbound jobs carry only `changed_fields` deltas.
- **Zero lost history:** `audit_history` is append-only, committed inside the same transaction as every mutation, and monthly range-partitioned (`PARTITION BY RANGE (created_at)`).
- **Compact B-trees at 5M+ rows:** Sequential 8-byte `BIGINT` identity keys avoid random-UUID B-tree page fragmentation.

```sql
-- =========================================================
-- 1. CUSTOMERS
-- =========================================================
CREATE TABLE customers (
    id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sf_id               VARCHAR(18),                        -- NULL until synced to SF
    name                TEXT NOT NULL,
    account_number      TEXT,
    status              TEXT NOT NULL DEFAULT 'active',
    phone               TEXT,
    city                TEXT,
    billing_address     JSONB,
    -- Sync & concurrency control
    version             BIGINT NOT NULL DEFAULT 1,
    field_meta          JSONB NOT NULL DEFAULT '{}'::jsonb, -- {"phone":{"ts":"...","src":"portal"}}
    sf_modstamp         TIMESTAMPTZ,                        -- Highest raw SF SystemModstamp seen
    last_outbound_nonce TEXT,                               -- Latest Portal_Sync_Nonce__c pushed
    is_deleted          BOOLEAN NOT NULL DEFAULT FALSE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX uq_customers_sf_id
    ON customers (sf_id) WHERE sf_id IS NOT NULL;

CREATE UNIQUE INDEX uq_customers_account_number
    ON customers (account_number) WHERE account_number IS NOT NULL AND is_deleted = FALSE;


-- =========================================================
-- 2. CONTACTS
-- =========================================================
CREATE TABLE contacts (
    id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id         BIGINT NOT NULL REFERENCES customers(id),
    sf_id               VARCHAR(18),
    first_name          TEXT,
    last_name           TEXT NOT NULL,
    email               TEXT,
    phone               TEXT,
    role                TEXT,
    -- Sync & concurrency control
    version             BIGINT NOT NULL DEFAULT 1,
    field_meta          JSONB NOT NULL DEFAULT '{}'::jsonb,
    sf_modstamp         TIMESTAMPTZ,
    last_outbound_nonce TEXT,
    is_deleted          BOOLEAN NOT NULL DEFAULT FALSE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX uq_contacts_sf_id
    ON contacts (sf_id) WHERE sf_id IS NOT NULL;

CREATE INDEX idx_contacts_customer_id
    ON contacts (customer_id) WHERE is_deleted = FALSE;

CREATE INDEX idx_contacts_email_lower
    ON contacts (LOWER(email)) WHERE email IS NOT NULL AND is_deleted = FALSE;


-- =========================================================
-- 3. AUDIT HISTORY (Immutable, Monthly Partitioned)
-- =========================================================
CREATE TABLE audit_history (
    id              BIGINT GENERATED ALWAYS AS IDENTITY,
    entity_type     TEXT NOT NULL CHECK (entity_type IN ('customer', 'contact')),
    entity_id       BIGINT NOT NULL,
    sf_id           VARCHAR(18),
    source          TEXT NOT NULL CHECK (source IN ('portal', 'salesforce', 'catchup_poll')),
    actor_id        TEXT NOT NULL,
    correlation_id  TEXT,                               -- Portal request ID or webhook eventId
    occurred_at     TIMESTAMPTZ NOT NULL,               -- Event timestamp (SF modstamp or portal edit_ts)
    changed_fields  JSONB NOT NULL,                     -- {"phone":{"oldValue":...,"newValue":...,"applied":true,"reason":"..."}}
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE audit_history_2026_12 PARTITION OF audit_history
    FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');

CREATE INDEX idx_audit_history_entity
    ON audit_history (entity_type, entity_id, created_at DESC);


-- =========================================================
-- 4. WEBHOOK DEDUPLICATION
-- =========================================================
-- Unpartitioned for global event_id uniqueness; cleaned via rolling 14-day batched DELETE
CREATE TABLE webhook_dedup (
    event_id        TEXT PRIMARY KEY,
    entity_type     TEXT NOT NULL CHECK (entity_type IN ('customer', 'contact')),
    sf_id           VARCHAR(18) NOT NULL,
    sf_modstamp     TIMESTAMPTZ,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_webhook_dedup_received_at
    ON webhook_dedup (received_at);


-- =========================================================
-- 5. OUTBOUND SYNC QUEUE (Transactional Outbox)
-- =========================================================
CREATE TABLE sync_outbox (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    entity_type      TEXT NOT NULL CHECK (entity_type IN ('customer', 'contact')),
    entity_id        BIGINT NOT NULL,
    op               TEXT NOT NULL CHECK (op IN ('insert', 'update', 'delete')),
    changed_fields   JSONB NOT NULL,
    field_timestamps JSONB NOT NULL,
    sync_nonce       TEXT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'in_flight', 'retry', 'done', 'dead_letter')),
    attempts         INT NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_at        TIMESTAMPTZ,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Tiny partial index containing only runnable work
CREATE INDEX idx_sync_outbox_poll
    ON sync_outbox (next_attempt_at, id)
    WHERE status IN ('pending', 'retry');

-- Enforces per-record FIFO ordering / prevents concurrent SF writes for the same record
CREATE INDEX idx_sync_outbox_active_entity
    ON sync_outbox (entity_type, entity_id, id)
    WHERE status IN ('pending', 'retry', 'in_flight');

CREATE INDEX idx_sync_outbox_dlq
    ON sync_outbox (updated_at DESC)
    WHERE status = 'dead_letter';

CREATE INDEX idx_sync_outbox_stale_locks
    ON sync_outbox (locked_at)
    WHERE status = 'in_flight';


-- =========================================================
-- 6. WATERMARKS & CLOCK CALIBRATION STATE
-- =========================================================
CREATE TABLE sync_watermarks (
    entity_type          TEXT PRIMARY KEY CHECK (entity_type IN ('customer', 'contact')),
    last_polled_modstamp TIMESTAMPTZ NOT NULL,
    last_verified_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE sync_runtime_state (
    key         TEXT PRIMARY KEY,                       -- e.g. 'sf_clock_offset_ms'
    value       JSONB NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

*Operational notes:* Purge `sync_outbox` rows in `status = 'done'` older than 24–72 hours in batches (`audit_history` holds permanent history). Avoid GIN indexes on `field_meta` or `changed_fields` on update-heavy tables.

---

## Section 5: Inbound Flow (Salesforce Webhook -> Postgres)

1. **Authenticate & validate:** `webhook-api` verifies the HMAC-SHA256 signature (`x-sf-signature`) and validates `{ eventId, entityType, sfId, occurredAt, actorId, changedFields }`. Return `401`/`400` on invalid requests.
2. **Single Postgres transaction (`BEGIN`):**
   - **Deduplicate:** `INSERT INTO webhook_dedup ... ON CONFLICT (event_id) DO NOTHING RETURNING event_id`. If 0 rows return -> `COMMIT` and return `200 OK` (`duplicate`).
   - **Lock row:** `SELECT ... FROM customers|contacts WHERE sf_id = $1 FOR UPDATE` (or initialize a new record if Salesforce originated it).
   - **Echo check & per-field merge:** Evaluate each field in `changedFields` using Section 7 & Section 9 rules. Never insert into `sync_outbox`.
   - **Update domain row (if any field applied or `isDeleted` changed):** Apply winning columns, update `field_meta`, increment `version`, and advance `sf_modstamp = GREATEST(sf_modstamp, occurredAt)`.
   - **Audit history:** Append to `audit_history` (`source = 'salesforce'`) whenever fields are applied, `isDeleted` changes, or stale/out-of-order deltas are rejected (`applied = false`). Pure echoes (`echo_ignored`) do not bump `version` or spam `audit_history`.
3. **`COMMIT` and return `200 OK`.**

---

## Section 6: Outbound Flow (Portal Save -> Salesforce API)

### Phase A: Portal Save (`portal-api`, 1 Postgres TX)
1. **Server-owned actor & causal timestamp:** Assign `actorId = auth.userId` and compute `edit_ts` server-side (Section 7).
2. **Optimistic lock & diff:** `SELECT ... FOR UPDATE`. Reject with `409 Conflict` if `expectedVersion` mismatches; diff submitted values against current values and return early if no synced field changed.
3. **Atomic commit:** Update `customers`/`contacts` (fields, `field_meta`, `version + 1`), insert `audit_history` (`source = 'portal'`), and insert `sync_outbox` (`status = 'pending'`, delta `changed_fields`, `sync_nonce`) in one transaction.

### Phase B: Outbound Sync Worker (`sync-worker`, async)
1. **Claim safely in per-record order:** Claim the oldest `seq`/`id` job (`status IN ('pending', 'retry') AND next_attempt_at <= NOW()`) via `FOR UPDATE SKIP LOCKED` for an entity with no `in_flight` job; set `status = 'in_flight'`, `locked_at = NOW()`.
2. **Global token bucket (counts ALL HTTP attempts):** Acquire 1 token from the rate limiter (`<= 80 req/sec` ceiling, `burstCapacity = 1`) **before every outbound Salesforce HTTP call**—including initial attempts, `429`/`503` retries, and `catchUp()` `queryAll` polls.
3. **Call Salesforce REST API:** `POST` (insert) or `PATCH` (update) with **only `changed_fields`** plus `Portal_Sync_Nonce__c`.
4. **Handle response:**
   - **2xx:** Update `sfClockOffsetMs` from SF's millisecond `systemModstamp` response, mark outbox `done` (backfilling `sf_id` onto the record and any queued updates for newly inserted rows), record `last_outbound_nonce`, and recover rate.
   - **429 / 5xx / network error:** Keep job on disk as `status = 'retry'` with exponential backoff + jitter (Section 10).
   - **4xx validation / schema error:** Move to `status = 'dead_letter'` (no infinite retries).
5. **Clean shutdown & crash recovery:** On `stop()`, interrupted jobs are released back to `retry` without incrementing `attempts`; on startup and periodically, `reclaimStaleInFlight()` recovers expired `in_flight` leases (`locked_at < NOW() - INTERVAL '2 minutes'`).

---

## Section 7: Conflict Handling (Hardened for Clock Skew)

Physical clocks across Salesforce and Postgres can drift by **1–3 seconds**. Raw `NOW()` vs `occurredAt` would let an older edit overwrite a newer one during skew.

1. **Continuous Clock-Offset Calibration (`sf_clock_offset_ms`):**
   - Measure `observedOffsetMs = local_now - sf_systemModstamp` from Salesforce `2xx` responses (falling back to HTTP `Date` headers only when `|offset| >= 1,500ms` to avoid 1-second header truncation jitter) and smooth into `sf_clock_offset_ms`.
   - Normalize incoming Salesforce timestamps before comparing:
     `normalized_sf_ts = webhook.occurredAt + sf_clock_offset_ms`.
2. **Causal Monotonic Bump on Portal Saves:**
   - Assign per-field portal timestamps via:
     ```sql
     edit_ts = GREATEST(
       NOW(),
       COALESCE(row.sf_modstamp + sf_clock_offset, '-infinity') + INTERVAL '1 millisecond',
       COALESCE((row.field_meta->f->>'ts')::timestamptz, '-infinity') + INTERVAL '1 millisecond'
     )
     ```
   - Any portal edit made *after* seeing a Salesforce update is guaranteed strictly greater than that Salesforce edit, even if SF's clock runs ahead.
3. **Per-Field Resolution & Skew-Window Flagging:**
   - **Exact fields compared:** `normalized_sf_ts` vs `row.field_meta[f].ts`.
   - **Different fields edited:** Both survive independently (outbound sends delta `changed_fields`; inbound evaluates only incoming fields).
   - **Same field edited:** Larger UTC timestamp wins; on exact millisecond tie, **Salesforce wins deterministically** so both systems converge.
   - **Residual ambiguity guard (`|normalized_sf_ts - stored_ts| <= 3s`):** Whenever an edit conflicts with the other system within 3 seconds, the deterministic winner is applied **and** `audit_history` tags `conflictWithinSkewWindow: true` (preserving both old and incoming values).

---

## Section 8: Duplicate Webhooks, Out-of-Order Webhooks & Full-Record Payloads

- **Duplicate webhooks:** Blocked atomically by `webhook_dedup` (`PRIMARY KEY (event_id)` + `ON CONFLICT DO NOTHING`). Replays return `200 OK` (`duplicate`) with zero row updates or duplicate `audit_history` entries.
- **Out-of-order webhooks (older `occurredAt` arrives later):** Passes `webhook_dedup` (distinct `eventId`), then fails `normalized_sf_ts >= field_meta[f].ts`.
  - **Do NOT overwrite** the current field value, `field_meta[f]`, or regress `sf_modstamp`.
  - **DO append to `audit_history`** with `occurred_at = payload.occurredAt` and `{ oldValue, newValue, applied: false, reason: 'stale_out_of_order' }` (or `'conflict_portal_won'`) so zero history is lost.
- **If Salesforce sends full records instead of `changedFields` (`isFullRecord: true`):**
  1. Never overwrite a field that currently has an active (`pending`, `retry`, `in_flight`) portal edit in `sync_outbox` (`conflict_portal_won`).
  2. Ignore unchanged fields (`incomingValue === currentPostgresValue`) so `audit_history` is not polluted with unchanged fields.
  3. Rely on Layer 2 value-equality diffing for echo suppression.

---

## Section 9: Stopping Infinite Sync Loops (Without Relying on `changedBy`)

`changedBy` (`SF_INTEGRATION_USER_ID`) is treated as an **optional telemetry hint only—never the correctness mechanism**. Loops are prevented by three layers:

1. **Layer 1: Structural Firewall:** Only `portal-api` writes to `sync_outbox`. `webhook-api` and `catchup-poller` **never** insert into `sync_outbox`, making ping-pong loops physically impossible.
2. **Layer 2: Value-Equality Guard (Zero SF Changes Required):** If `incomingValue === currentPostgresValue`, the field is already converged—skip row mutation, skip `version` bump, and skip fake `audit_history` entries (`echo_ignored`). If a Salesforce Flow/Apex trigger mutated a *derived* field in the same transaction, its value will differ and get applied to Postgres (without bouncing back). Likewise, `portal-api` does not enqueue no-op edits.
3. **Layer 3: Sync Correlation Nonce (`Portal_Sync_Nonce__c`):** `sync-worker` stamps a UUID nonce per outbound request and stores `last_outbound_nonce` on the record; matching `syncNonce === record.lastOutboundNonce` confirms our own write even when sharing a Salesforce user.

---

## Section 10: 6-Hour Salesforce Outage Recovery & Resilience

### 1. What Stays on Disk (Surviving Worker Restarts)
`sync-worker` holds no authoritative state in memory. All durable state persists on disk (WAL-backed Postgres / atomic `fsync`+`rename` in the local prototype):
- `sync_outbox` (`pending`, `retry`, `in_flight` jobs)
- `reclaimStaleInFlight()` lease recovery for `in_flight` jobs after crashes
- `sync_watermarks` (`last_polled_modstamp` for catch-up polling)
- `webhook_dedup` and `audit_history`

### 2. Handling `429` and `503`
- **`429 Too Many Requests`:** Respect `Retry-After` if present; otherwise exponential backoff + jitter, keep job in `retry`, and halve the token bucket rate (AIMD) while ramping back up on `2xx` successes.
- **`503` / network failures:** Keep job in `retry` with exponential backoff + jitter (never `dead_letter`). After consecutive failures (e.g., 5–10), trip a circuit breaker cooldown before probing with 1 request (`half-open`).

### 3. Catching Up on Missed Webhooks
Once Salesforce recovers, `sync-worker` polls `GET /queryAll` (`WHERE SystemModstamp >= watermark - 5 minutes`) in paginated chunks, feeding every record through the exact same idempotent `WebhookHandler` merge path (`source = 'catchup_poll'`) and advancing `sync_watermarks` after each slice.

---

## Section 11: 6-Hour Backlog Drain Math

- **Outage duration:** `6 hours = 6 * 3,600 = 21,600 seconds`
- **Safe outbound rate ceiling:** `R_cap = 80 req/sec` *(leaving `20 req/sec` headroom under 100 req/sec)*
- **Accumulated backlog:**
  - Average (`5 edits/sec`): `5 * 21,600 = 108,000 updates`
  - Sustained peak (`20 edits/sec`): `20 * 21,600 = 432,000 updates`

**Drain time with ongoing edits (`R_net = R_cap - R_incoming`):**
- **Case A — Avg backlog (`108,000`), draining during normal traffic (`5/sec`):**
  - `R_net = 80 - 5 = 75 req/sec`
  - `108,000 / 75 = 1,440 seconds` -> `1,440 / 60 = 24 minutes`
- **Case B — Avg backlog (`108,000`), draining during peak traffic (`20/sec`):**
  - `R_net = 80 - 20 = 60 req/sec`
  - `108,000 / 60 = 1,800 seconds` -> `1,800 / 60 = 30 minutes`
- **Case C — Peak backlog (`432,000`), draining during peak traffic (`20/sec`):**
  - `R_net = 80 - 20 = 60 req/sec`
  - `432,000 / 60 = 7,200 seconds` -> `7,200 / 60 = 120 minutes` *(2 hours)*
- **Inbound `queryAll` catch-up overhead:** At 2,000 records/call, `108,000 / 2,000 = 54 calls` (`< 3 seconds` from the `20 req/sec` headroom). If 24-hour SF API quotas are tight, batching via **SObject Collections** (200 records/call) reduces `108,000` calls to `540 calls` (`< 10 seconds`).

---

## Section 12: Monitoring, Paging Thresholds & Out of Scope

### Concrete Metrics & Paging Thresholds

| Metric | Measurement | Warn (Ticket / Slack) | Page On-Call |
| :--- | :--- | :--- | :--- |
| **1. Outbound Sync Lag** (`sync_outbox_oldest_pending_age_seconds`) | `NOW() - MIN(created_at)` for `status IN ('pending', 'retry', 'in_flight')` | `> 20s` for `3 min` | **`> 60s` for `5 min`** |
| **2. Permanent Sync Failures** (`sync_outbox_dead_letter_new_count`) | New `sync_outbox` transitions to `dead_letter` (`4xx` rejections) | `>= 1` row in `5 min` | **`>= 25` rows in `10 min`** |
| **3. Inbound Staleness & Errors** (`inbound_sync_staleness_seconds`, `webhook_5xx_rate`) | `NOW() - GREATEST(last_webhook_at, last_verified_poll_at)` + HTTP 5xx % | `> 120s` stale or `5xx > 1%` for `3 min` | **`> 300s` stale or `5xx > 5%` for `3 min`** |

### Out of Scope (v1)
- Dynamic admin UI for field-mapping auto-discovery
- One-time initial 5M-record Bulk API 2.0 backfill pipeline
- Salesforce Lead conversion and Account/Contact duplicate merge orchestration
- Bulk CSV uploads inside the Ops Portal
- Multi-org Salesforce or active-active multi-region Postgres

---

## Appendix: Local Zero-Dependency Verification Prototype

A runnable Node 20+ TypeScript verification suite lives in `src/` (run via `npm install && npm run demo`):
- `src/types.ts` & `src/store.ts`: Atomic `./data/db.json` persistence (`tmp` + `fsyncSync` + `renameSync`), causal timestamps, and outbox queue transitions.
- `src/fake-salesforce.ts`: Local `node:http` Salesforce mock with sliding-window `429` rate limit, `503` outage toggle, `queryAll`, and webhook echoes.
- `src/webhook-handler.ts`: Inbound HMAC validation, `eventId` dedup, loop suppression, per-field LWW, and out-of-order audit logging.
- `src/sync-worker.ts`: Token-bucket rate limiter (applied to every HTTP attempt including retries and `catchUp()`), backoff/circuit breaker, and clean `stop()`.
- `src/demo.ts`: Automated 5-case verification runner (`npm run demo`).
