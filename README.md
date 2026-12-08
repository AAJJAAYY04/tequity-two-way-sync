# Two-Way Sync Demo (Salesforce ↔ Operations Portal)

A zero-runtime-dependency Node 20+ TypeScript prototype demonstrating the core correctness and resilience rules for two-way sync between Salesforce and an internal operations portal.

## Prerequisites

- **Node.js 20+**
- `npm install` (dev dependencies only: `typescript`, `tsx`, `@types/node`)

## Quick Start

```bash
npm install
npm run demo
```

To type-check without running the demo:

```bash
npm run typecheck
```

## Architecture Mapping

| File | Role |
| :--- | :--- |
| [src/types.ts](src/types.ts) | Domain records (`fieldMeta`, `version`, `sfModstamp`, `lastOutboundNonce`), audit entries, outbox jobs, and webhook payloads |
| [src/store.ts](src/store.ts) | Atomic `./data/db.json` persistence (same-dir `.tmp` + `fsyncSync` + `renameSync`), transactional `portalSave`, and outbox state transitions |
| [src/fake-salesforce.ts](src/fake-salesforce.ts) | `node:http` Salesforce mock with `POST`/`PATCH`/`queryAll`, sliding-window rate limit (`429`), outage toggle (`503`), and automatic webhook echoes |
| [src/webhook-handler.ts](src/webhook-handler.ts) | Inbound webhook processor (`eventId` dedup, loop/echo suppression, per-field timestamp LWW, and out-of-order audit logging) |
| [src/sync-worker.ts](src/sync-worker.ts) | Outbound worker with adaptive token-bucket rate limiter, exponential backoff + circuit breaker, clean `stop()`, and `catchUp()` poller |
| [src/demo.ts](src/demo.ts) | End-to-end verification runner covering all 5 scenarios |

## Scenarios Verified by `npm run demo`

1. **Concurrent different-field edits:** Sales edits `phone` in Salesforce while Finance edits `city` in the portal—both survive with full `auditLogs`.
2. **Duplicate webhook deduplication:** Replaying the same `eventId` returns `duplicate` with no version bump or extra audit entries.
3. **Out-of-order webhooks:** A late webhook with an older `occurredAt` does not overwrite the newer field value, while still appending to `auditLogs` (`applied: false`, `reason: 'stale_out_of_order'`).
4. **Loop / echo suppression:** Outbound portal updates echoed back from Fake Salesforce are ignored with zero extra outbound API calls or queued jobs (tested both with `syncNonce` and fallback value-equality when `actorId` is shared).
5. **503 outage & restart durability:** During a simulated Salesforce `503` outage, 8 portal edits persist to `./data/db.json`, the store and worker are destroyed and recreated from disk, and the backlog drains cleanly under the rate limit once Salesforce recovers.
