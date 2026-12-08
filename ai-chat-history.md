# AI Chat History — Salesforce ↔ Postgres Two-Way Sync

Workspace: `d:\Workspace\tequity-two-way-sync`
Date: `2026-12-08`

---

## Turn 1

### User
> I'm designing a two-way sync between Salesforce and our internal operations portal (Postgres) for about 5M customer and contact records. Salesforce sends webhooks when records change, and we call Salesforce's REST API (capped at 100 req/sec) when portal users save edits. Normal sync SLA is under 30 seconds.
>
> Before getting into schemas, help me lay out Sections 1 and 2 of my design doc:
> First, the assumptions and open questions I should ask—like peak vs quiet edit rate (I'm thinking 20 edits/sec peak, 5 avg—does that sound reasonable?), whether webhooks send only changed fields or the whole record, whether we can poll Salesforce after a 6-hour outage, simultaneous edits by two portal users, and where the timestamp/actor comes from on portal edits. For each assumption, add one line on what breaks or changes if the answer goes the other way.
> Second, a simple ASCII diagram showing who calls whom, and let's decide whether the webhook endpoint and outbound sync worker should be one service or two separate processes.

### Assistant

#### Section 1: Assumptions & Open Questions

**Rate check: Is 20 edits/sec peak, 5 avg reasonable?**
For human-driven edits across 5M records, **5 avg / 20 peak is plausible** (~432k edits/day, or ~8.6% of records touched daily), and comfortably under your **100 req/sec** instantaneous cap. Two caveats to verify immediately:
1. **Batch/automated spikes on the Salesforce side:** A single Salesforce Data Loader job, marketing sync, or Apex trigger can easily emit **hundreds to thousands of record changes per second**, blowing past 20/sec on inbound webhooks.
2. **Salesforce 24-hour API quota:** 5 outbound edits/sec = **432,000 REST calls/day** if sent 1-by-1. Depending on your Salesforce edition and license count, your daily API call quota may bottleneck long before the 100 req/sec rate limit—check whether you need Salesforce's **Composite / SObject Collections API** (up to 200 records per call).

**Core Assumptions (with failure/change impact)**
1. **Edit rates stay near ~5 edits/sec avg, ~20 edits/sec normal peak (and bulk SF imports are bounded or separate).**
   - *If it goes the other way:* Bulk Salesforce updates will overwhelm synchronous webhook processing (requiring a durable ingestion buffer), and high outbound rates will require batching via SObject Collections to stay under 100 req/sec and daily API quotas.
2. **Salesforce webhooks deliver only changed field names/values (or change notifications), not guaranteed full record snapshots—or vice versa, you must know which.** *(Open question for SF team)*
   - *If it goes the other way:* If webhooks send **only changed fields**, out-of-order delivery causes partial-update anomalies and requires a read-back or per-field versioning; if they send the **whole record**, you must diff against Postgres (or track per-field timestamps) so stale unchanged fields in a webhook don't overwrite newer portal edits.
3. **We can poll Salesforce via REST/SOQL (`SystemModstamp >= watermark`) to catch up after up to a 6-hour outage.** *(Open question: verify `SystemModstamp` indexing, API permissions, and Bulk/Query limits)*
   - *If it goes the other way:* If polling is disallowed or hits 24h API/query timeouts over a 6-hour window (~108k+ records at 5/sec), you will silently lose updates dropped during webhook downtime and will need Salesforce Event Relay / Pub/Sub API replay or a Bulk API 2.0 backfill job.
4. **Simultaneous edits by two portal users on the same record are resolved cleanly in Postgres before sync (e.g., optimistic locking with `version` / `updated_at` check on save).**
   - *If it goes the other way:* Without optimistic locking in the portal API, two concurrent user saves cause silent last-write-wins overwrites inside Postgres *and* enqueue out-of-order outbound sync jobs that can leave Postgres and Salesforce permanently diverged.
5. **Portal edit timestamps and actors are assigned by the Postgres/portal backend (`NOW()` in UTC + authenticated `user_id`), never trusted from browser clients.**
   - *If it goes the other way:* Client clocks drift (breaking last-write-wins comparisons against Salesforce `SystemModstamp` by minutes or hours), and spoofed/missing actor IDs break audit trails and loop detection.
6. **We can reliably distinguish our own outbound writes from real Salesforce user edits (e.g., via a dedicated Salesforce Integration User `LastModifiedById`, or a sync token/correlation field).** *(Open question)*
   - *If it goes the other way:* Every outbound portal edit triggers an inbound Salesforce webhook back to us, creating an infinite ping-pong sync loop that burns through the 100 req/sec cap and daily API quota.
7. **Salesforce webhooks are at-least-once and may arrive duplicated or out of order, with a short HTTP response timeout (typically a few seconds).** *(Open question: exact SF mechanism—Apex callout, Outbound Message, or Flow/Event)*
   - *If it goes the other way:* Doing heavy DB work or calling Salesforce synchronously inside the webhook handler will cause SF timeouts and retry storms; you must also make webhook ingestion idempotent (dedupe by event ID or `SystemModstamp`).
8. **Deletes and Salesforce record merges (e.g., duplicate Contact/Account merges) are in scope or explicitly excluded.** *(Open question)*
   - *If it goes the other way:* Standard update webhooks often miss merges or soft-deletes (`IsDeleted`), leaving orphaned or ghost records in Postgres unless you also poll `queryAll` / `getDeleted` or subscribe to CDC delete/undelete events.
9. **Salesforce validation rules, required fields, or locked records can reject valid portal edits (partial failure).** *(Open question: who owns fixing rejected edits?)*
   - *If it goes the other way:* Retrying a 400 validation error indefinitely clogs the outbound queue; you need a dead-letter state and a portal UI surface so ops users can fix and resubmit rejected edits.

#### Section 2: High-Level Architecture & Process Boundary

```text
+-------------------+         HTTP (save edit)         +-----------------------+
|   Ops Portal UI   | -------------------------------> |    Portal Backend     |
+-------------------+                                  +-----------------------+
                                                                   |
                                                         1 TX: write domain row
                                                         + insert outbox event
                                                                   v
+-------------------+         HTTP POST (webhook)      +-----------------------+
|                   | -------------------------------> |  Webhook Endpoint     |
|                   |                                  |  (verify + enqueue)   |
|    Salesforce     |                                  +-----------------------+
|  (CRM + APIs)     |                                              |
|                   |      REST API (<= 100 req/sec)               v
|                   | <------------------------------- +-----------------------+
|                   |                                  |       Postgres        |
|                   |      Catch-up Poll (post-outage) | - customers/contacts  |
|                   | <------------------------------- | - sync_outbox         |
+-------------------+                                  | - sync_inbox / state  |
                                                       +-----------------------+
                                                                   ^
                                                                   |
                                                       +-----------------------+
                                                       |  Outbound Sync Worker |
                                                       |  + Catch-up Poller    |
                                                       +-----------------------+
```

**Decision: One Service or Two Separate Processes?**
**Recommendation: Deploy as two separate runtime processes** from **one shared repo/codebase** (modular monolith with two entrypoints: `webhook-api` and `sync-worker`) for rate-limiting/concurrency separation, failure & backpressure isolation, and safe operational controls while sharing schema, mappings, and types.

---

## Turn 2

### User
> Next, how should I break this whole sync problem into smaller subproblems in the order I'd actually build them (tackling the riskiest parts first)? Don't add extra infra components unless a subproblem really needs it.
>
> After that, help me design the Postgres tables for customers, contacts, audit history, webhook deduplication, and the outbound sync queue. Remember we have 5M records, edits to different fields on the same record both need to survive, and we can't lose any edit history. Add the main indexes we'd need too.

### Assistant

#### Part 1: Build Order (Riskiest Subproblems First, No Extra Infra)
At **5 avg / 20 peak edits/sec**, Postgres (`SELECT ... FOR UPDATE SKIP LOCKED`, partial indexes, native partitioning) handles the queue, rate-limit coordination, deduplication, and audit log without Kafka/SQS/Redis.
1. **Field-Level Merge & Loop-Prevention Engine (Pure Logic First)**
2. **Core Postgres Schema, Partitioning & 5M-Row Backfill Strategy**
3. **Transactional Portal Writes + Outbound Sync Worker**
4. **Inbound Webhook Endpoint & Idempotent Ingestion**
5. **Post-Outage Catch-Up Poller (6-Hour Recovery) & Delete/Merge Handling**
6. **Observability, DLQ Replay & Soak Testing**

#### Part 2: Postgres Schema Design (5M-Record Ready)
- **Per-field merge:** `customers`/`contacts` carry `version` plus `field_meta JSONB` (`{"phone": {"ts": "...", "src": "portal"}}`), and `sync_outbox` carries only `changed_fields` deltas.
- **Immutable history:** `audit_history` is append-only, written in the same transaction as every mutation, and monthly range-partitioned (`PARTITION BY RANGE (created_at)`).
- **Tables & indexes defined:** `customers`, `contacts`, `audit_history`, `webhook_dedup`, and `sync_outbox` with partial indexes (`uq_customers_sf_id`, `uq_contacts_sf_id`, `idx_contacts_customer_id`, `idx_audit_history_entity`, `idx_webhook_dedup_received_at`, `idx_sync_outbox_poll`, `idx_sync_outbox_active_entity`, `idx_sync_outbox_dlq`, `idx_sync_outbox_stale_locks`).

---

## Turn 3

### User
> those are the rules 
> Inbound flow from webhook to Postgres
>
> Outbound flow from a portal save to the Salesforce API
>
> Conflict handling when both sides edit the same record (different fields vs same field—name the exact field we compare)
>
> Duplicate webhooks and out-of-order webhooks (if an older occurredAt arrives later, keep it in history without overwriting the newer value). Also note what changes if Salesforce sends the full record instead of just changedFields.
>
> Stopping infinite sync loops when our own update bounces back from Salesforce.

### Assistant
Laid out the 5 rule sets matching the schema:
1. **Inbound flow:** Authenticate & validate -> echo check -> single Postgres TX (`webhook_dedup` `ON CONFLICT DO NOTHING`, `SELECT ... FOR UPDATE`, per-field `occurredAt` vs `field_meta[f].ts` merge, update domain row without touching `sync_outbox`, append `audit_history`).
2. **Outbound flow:** Phase A (`portal-api` atomic TX: server `NOW()`, optimistic `version` check, delta diff, update domain row + `audit_history` + `sync_outbox`) and Phase B (`sync-worker`: `FOR UPDATE SKIP LOCKED` oldest per-entity, token bucket under 100 req/sec, `PATCH`/`POST` delta only, `429`/`5xx` retry with backoff, `4xx` -> `dead_letter`, stale lease recovery).
3. **Conflict handling:** Compares `webhook.occurredAt` against `row.field_meta[f].ts`. Different fields both survive; same field uses LWW with deterministic Salesforce tie-breaker on exact millisecond ties.
4. **Duplicates, out-of-order & full-record payloads:** Duplicate `eventId` ignored via `webhook_dedup`; older `occurredAt` skips domain overwrite and logs `applied: false, reason: 'stale_out_of_order'` in `audit_history`; full-record mode requires protecting active `sync_outbox` fields, diffing against last SF snapshot for `audit_history`, and diff-based echo suppression.
5. **Stopping infinite sync loops:** Structural firewall (`webhook-api` never inserts into `sync_outbox`) + dedicated integration user `actorId` check + derived-field diff handling + no-op diff guard on portal saves.

---

## Turn 4

### User
> Wait, reading through those conflict and loop rules, two things feel shaky to me:
>
> What if Salesforce's server clock and our server clock are off by 2–3 seconds? Wouldn't a plain timestamp comparison occasionally let an older edit overwrite a newer one?
>
> Relying only on changedBy (like a dedicated integration user) to stop sync loops feels risky—what if Salesforce doesn't give us a separate sync user or we can't rely on that field?
>
> How can we harden both of these without making the design overcomplicated? Let's update Sections 7 and 9 with the stronger approach.

### Assistant
Updated **Section 7** and **Section 9**:
- **Section 7 (Clock-Skew Hardening):**
  1. Continuous clock-offset calibration (`sf_clock_offset_ms = postgres_now - sf_server_time`, applied as `normalized_sf_ts = webhook.occurredAt + sf_clock_offset_ms`).
  2. Causal monotonic bump on portal saves (`edit_ts = GREATEST(NOW(), sf_modstamp + sf_clock_offset + 1ms, field_meta[f].ts + 1ms)`).
  3. Residual `<= 3s` skew-window conflict tagging (`conflict_within_skew_window: true`) in `audit_history`.
- **Section 9 (Loop Suppression Without Relying on `changedBy`):**
  1. Layer 1: Structural firewall (`webhook-api` and `catchup-poller` never insert into `sync_outbox`).
  2. Layer 2: Value-equality check (`incomingValue === currentPostgresValue` -> `echo_ignored` with no mutation, no version bump, no fake audit spam).
  3. Layer 3: Optional `Portal_Sync_Nonce__c` correlation field (exact causal echo proof even with a shared user, while still applying extra SF-trigger-derived fields).

---

## Turn 5

### User
> Makes much more sense now. Let's finish Sections 10, 11, and 12 of DESIGN.md:
>
> For the 6-hour Salesforce outage: explain what stays on disk so a worker restart doesn't lose pending updates, how we handle 429s/503s, and how we catch up on missed webhooks once Salesforce is back.
>
> Show the exact math (with the division) for how many minutes it takes to drain the 6-hour backlog using our assumed edit rate, staying safely under the 100 req/sec limit (say 80 req/sec), and factor in new edits still coming in while we drain.
>
> Give me 3 concrete metrics to monitor with exact thresholds for when to page someone, plus a short out-of-scope list.

### Assistant
- **Section 10 (6-Hour Outage Recovery):** `sync_outbox`, lease recovery for `in_flight`, `sync_watermarks`, `webhook_dedup`, and `audit_history` stay on WAL-backed disk; `429` triggers `Retry-After` / exponential backoff + AIMD rate halving; `503`/timeouts trigger backoff + circuit breaker (never `dead_letter`); catch-up poller uses `queryAll` from `sync_watermarks` minus 5-minute overlap through the idempotent inbound merge path.
- **Section 11 (Exact Drain Math):**
  - 6 hours = `21,600 seconds`.
  - Backlog: `5 * 21,600 = 108,000` (avg) or `20 * 21,600 = 432,000` (peak).
  - Case A (avg backlog `108,000`, `5/s` incoming): `108,000 / (80 - 5) = 108,000 / 75 = 1,440s` -> `1,440 / 60 = 24 minutes`.
  - Case B (avg backlog `108,000`, `20/s` incoming): `108,000 / (80 - 20) = 108,000 / 60 = 1,800s` -> `1,800 / 60 = 30 minutes`.
  - Case C (peak backlog `432,000`, `20/s` incoming): `432,000 / 60 = 7,200s` -> `7,200 / 60 = 120 minutes`.
  - Inbound `queryAll`: `108,000 / 2,000 = 54 calls` (< 3s).
- **Section 12 (Metrics & Out of Scope):**
  1. `sync_outbox_oldest_pending_age_seconds`: Warn `> 20s` for `3 min`; Page `> 60s` for `5 min`.
  2. `sync_outbox_dead_letter_new_count`: Warn `>= 1` in `5 min`; Page `>= 25` in `10 min`.
  3. `inbound_sync_staleness_seconds` & `webhook_5xx_rate`: Warn `> 120s` or `5xx > 1%` for `3 min`; Page `> 300s` or `5xx > 5%` for `3 min`.
  - Out of scope: dynamic field-mapping UI, initial 5M backfill, Lead conversion & SF record merges, portal bulk CSV uploads, multi-org SF / active-active Postgres.

---

## Turn 6

### User
> Design doc is ready. I've got a little extra time, so I want to build a small Node 20+ TypeScript demo to prove the 4 core rules actually work. Let's keep it zero-dependency at runtime (just Node built-ins, no Postgres needed for the local demo) so npm install && npm run demo just works.
>
> Start by writing src/types.ts and src/store.ts. Store everything in a local ./data/db.json file using atomic writes (temp file + rename) so pending outbox jobs, records, processed eventIds, and audit logs survive if the process restarts.

### Assistant
- Implemented `src/types.ts` and `src/store.ts` (`JsonStore` using same-directory `.tmp` + `fs.fsyncSync` + `fs.renameSync` for atomic `./data/db.json` writes, `transact()` with rollback, `portalSave()` with optimistic locking + causal timestamps, and outbox state methods).
- Enabled `"types": ["node"]` and `"lib": ["esnext"]` in `tsconfig.json`.
- Verified `.\node_modules\.bin\tsc.cmd --noEmit` passed with 0 errors.

---

## Turn 7

### User
> Now let's write src/fake-salesforce.ts using Node's http module. It should mock Salesforce's create/update endpoints, enforce a configurable rate limit (say 5 req/sec for the demo and return 429 if we go over), have a simple toggle to simulate an outage (503), and echo a webhook back to our portal whenever a record updates so we can test loop prevention for real.

### Assistant
- Implemented `src/fake-salesforce.ts` (`FakeSalesforceServer`) using `node:http`, `node:crypto`, and `fetch`: mocks `POST`/`PATCH`/`GET` sObject endpoints + `GET queryAll`, enforces a sliding 1-second rate limit returning `429`, supports `setOutage(true/false)` returning `503`, and automatically posts signed webhook echoes back to `webhookUrl`.
- Verified `.\node_modules\.bin\tsc.cmd --noEmit` passed with 0 errors.

---

## Turn 8

### User
> Let's build src/webhook-handler.ts matching the exact rules we wrote in DESIGN.md: skip duplicate eventIds, stop sync loops using both our primary and fallback checks, merge field-level edits properly, and log out-of-order webhooks into audit_history without overwriting newer values.

### Assistant
- Implemented `src/webhook-handler.ts` (`WebhookHandler`) with HTTP `POST /webhooks/salesforce` + HMAC verification, `eventId` deduplication via `processedEventIds`, structural + `syncNonce` + value-equality loop suppression, clock-offset normalized per-field timestamp LWW, full-record active-outbox field protection, and `auditLogs` recording for out-of-order updates (`applied: false, reason: 'stale_out_of_order'`).
- Verified `.\node_modules\.bin\tsc.cmd --noEmit` passed with 0 errors.

---

## Turn 9

### User
> Next, write src/sync-worker.ts. It should expose savePortalEdit (stamps server UTC time, saves the record + audit log + pending outbox job atomically) and a sync worker loop with a token-bucket rate limiter. If Fake Salesforce returns 503/429 or fails, keep the job on disk in the outbox with backoff/retry. Add a stop() method too so I can cleanly simulate a server restart in the demo.

### Assistant
- Implemented `src/sync-worker.ts` (`savePortalEdit`, `TokenBucketRateLimiter`, and `SyncWorker`) with atomic portal saves, AIMD token-bucket pacing, exponential backoff + jitter on `429`/`503`, circuit breaker, `dead_letter` on permanent `4xx`, clean `stop()` requeuing interrupted jobs, `drain()`, and `catchUp()`.
- Verified `.\node_modules\.bin\tsc.cmd --noEmit` passed with 0 errors.

---

## Turn 10

### User
> Let's write src/demo.ts and a brief README.md. Running npm run demo should walk through and print clear pass/fail output for all 5 cases against our Fake Salesforce:
>
> Sales edits phone and Finance edits city — both survive with full history
>
> Same eventId sent twice — duplicate skipped
>
> Older timestamp for phone arrives after a newer one — current value stays, older edit still in audit log
>
> Portal update gets echoed back as a webhook from Fake Salesforce — ignored, zero extra outbound calls
>
> Fake Salesforce goes down (503), portal saves 8 edits to disk, we kill and recreate the store + worker from disk (simulating restart), bring Fake Salesforce back up, and watch the backlog drain under the rate limit.

### Assistant
- Implemented `src/demo.ts` and `README.md`, and updated `package.json` with `"demo": "tsx src/demo.ts"` and `"typecheck": "tsc --noEmit"`.
- Fixed `JsonStore.transact()` to reload `./data/db.json` before mutations (preventing cross-instance clobbering) and set `TokenBucketRateLimiter` default `burstCapacity = 1` so `4 req/sec` respects a 1-second sliding window of `5 req/sec` with zero `429`s.
- Ran `tsc --noEmit` and `npm.cmd run demo` — **5/5 cases passed** (`8/8 jobs survived restart on disk and drained in 1873ms (429s=0)`).

---

## Turn 11

### User
> Wait—I just checked sync-worker.ts against the brief. The rate limit cap is supposed to count retries too, not just successful calls. Can you verify that our token bucket consumes a token before every HTTP attempt (including retries on 429/503) and make sure the code matches our DESIGN.md 100%?

### Assistant
- Confirmed `SyncWorker.runLoop()` acquires a token from `rateLimiter.acquire()` before every `dispatchJob()` HTTP attempt (both initial `pending` and `retry` attempts).
- Updated `SyncWorker.catchUp()` to also acquire a rate-limiter token before `GET /queryAll` and throttle down on `429`.
- Added `incrementAttempts = true` to `JsonStore.markOutboxRetry()` (passing `false` on clean `SyncWorker.stop()` aborts) and updated `WebhookHandler` to always record `isDeleted` transitions in `auditChangedFields`.
- Re-ran `tsc --noEmit` and `npm.cmd run demo` — **5/5 cases passed** (`8/8 jobs survived restart on disk and drained in 1865ms (429s=0)`).
