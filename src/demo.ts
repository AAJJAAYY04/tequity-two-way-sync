import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { FakeSalesforceServer } from './fake-salesforce.js';
import { JsonStore } from './store.js';
import { SyncWorker } from './sync-worker.js';
import type { WebhookPayload } from './types.js';
import { WebhookHandler, type WebhookProcessResult } from './webhook-handler.js';

const DB_PATH = path.resolve(process.cwd(), 'data', 'db.json');
const WEBHOOK_SECRET = 'demo-webhook-secret';

async function postSignedWebhook(
  webhookUrl: string,
  payload: WebhookPayload,
  secret: string,
): Promise<{ statusCode: number; body: WebhookProcessResult }> {
  const raw = JSON.stringify(payload);
  const sig = crypto.createHmac('sha256', secret).update(raw).digest('hex');
  const resp = await fetch(webhookUrl, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'x-sf-signature': sig,
    },
    body: raw,
  });
  const body = (await resp.json()) as WebhookProcessResult;
  return { statusCode: resp.status, body };
}

async function runCase(
  index: number,
  title: string,
  fn: () => Promise<string>,
): Promise<boolean> {
  try {
    const detail = await fn();
    console.log(`[PASS] Case ${index}: ${title}`);
    console.log(`       ${detail}`);
    return true;
  } catch (err: unknown) {
    const message = err instanceof Error ? err.message : String(err);
    console.error(`[FAIL] Case ${index}: ${title}`);
    console.error(`       ${message}`);
    return false;
  }
}

async function main(): Promise<void> {
  const store = new JsonStore(DB_PATH);
  store.reset();

  const webhookHandler = new WebhookHandler({
    store,
    webhookSecret: WEBHOOK_SECRET,
    integrationUserId: 'sf-integration-user',
    skewWindowMs: 3_000,
  });
  const { webhookUrl } = await webhookHandler.start();

  const sf = new FakeSalesforceServer({
    rateLimitPerSec: 5,
    webhookUrl,
    webhookSecret: WEBHOOK_SECRET,
    integrationUserId: 'sf-integration-user',
    webhookDelayMs: 10,
  });
  const { baseUrl: sfBaseUrl } = await sf.start();

  let worker = new SyncWorker({
    store,
    salesforceBaseUrl: sfBaseUrl,
    webhookHandler,
    rateLimitPerSec: 4,
    pollIntervalMs: 30,
    baseBackoffMs: 100,
    maxBackoffMs: 1_000,
    circuitBreakerThreshold: 3,
    circuitCooldownMs: 250,
  });
  worker.start();

  console.log('=== Two-Way Sync Demo (Node 20+ / Zero Runtime Dependencies) ===');
  console.log(`DB file:         ${DB_PATH}`);
  console.log(`Fake Salesforce: ${sfBaseUrl} (limit: 5 req/sec)`);
  console.log(`Webhook URL:     ${webhookUrl}`);
  console.log('');

  let cust1SfId = '';
  const results: boolean[] = [];

  try {
    // Seed initial customer record from portal -> SF
    worker.savePortalEdit({
      entityType: 'customer',
      id: 'cust-1',
      actorId: 'ops-seed',
      updates: {
        name: 'Acme Corp',
        phone: '+1-555-0100',
        city: 'Austin',
        status: 'active',
      },
    });
    await worker.drain();
    await sf.waitForPendingWebhooks();

    const seeded = store.getRecord('customer', 'cust-1');
    assert.ok(seeded?.sfId, 'Seeded customer should have sfId');
    cust1SfId = seeded.sfId;

    // -----------------------------------------------------------------------
    // Case 1: Sales edits phone (SF) and Finance edits city (Portal)
    // -----------------------------------------------------------------------
    results.push(
      await runCase(
        1,
        'Sales edits phone and Finance edits city — both survive with full history',
        async () => {
          const sfEditTime = new Date(Date.now() + 20).toISOString();
          sf.simulateSalesforceEdit({
            entityType: 'customer',
            sfId: cust1SfId,
            actorId: 'sales-rep-1',
            occurredAt: sfEditTime,
            fields: { phone: '+1-555-0199' },
          });

          worker.savePortalEdit({
            entityType: 'customer',
            id: 'cust-1',
            actorId: 'finance-user-1',
            updates: { city: 'New York' },
          });

          await worker.drain();
          await sf.waitForPendingWebhooks();

          const pgRec = store.getRecord('customer', 'cust-1');
          const sfRec = sf.getRecord(cust1SfId);
          assert.ok(pgRec && sfRec, 'Record must exist in both Postgres and Salesforce');
          assert.equal(pgRec.fields.phone, '+1-555-0199');
          assert.equal(pgRec.fields.city, 'New York');
          assert.equal(sfRec.fields.phone, '+1-555-0199');
          assert.equal(sfRec.fields.city, 'New York');

          const logs = store.getAuditLogs('customer', 'cust-1');
          const hasSalesPhone = logs.some(
            (l) => l.actorId === 'sales-rep-1' && l.changedFields.phone?.newValue === '+1-555-0199',
          );
          const hasFinanceCity = logs.some(
            (l) =>
              l.actorId === 'finance-user-1' && l.changedFields.city?.newValue === 'New York',
          );
          assert.ok(hasSalesPhone && hasFinanceCity, 'Both edits must exist in auditLogs');

          return `Postgres & SF converged: phone=${String(pgRec.fields.phone)}, city=${String(pgRec.fields.city)} (audit entries=${logs.length})`;
        },
      ),
    );

    // -----------------------------------------------------------------------
    // Case 2: Same eventId sent twice — duplicate skipped
    // -----------------------------------------------------------------------
    results.push(
      await runCase(2, 'Same eventId sent twice — duplicate skipped', async () => {
        const dupPayload: WebhookPayload = {
          eventId: 'evt-dup-check-001',
          entityType: 'customer',
          sfId: cust1SfId,
          occurredAt: new Date(Date.now() + 100).toISOString(),
          actorId: 'sales-rep-2',
          changedFields: { status: 'vip' },
        };

        const first = await postSignedWebhook(webhookUrl, dupPayload, WEBHOOK_SECRET);
        assert.equal(first.statusCode, 200);
        assert.equal(first.body.status, 'applied');

        const versionAfterFirst = store.getRecord('customer', 'cust-1')?.version;
        const auditCountAfterFirst = store.getAuditLogs('customer', 'cust-1').length;

        const second = await postSignedWebhook(webhookUrl, dupPayload, WEBHOOK_SECRET);
        assert.equal(second.statusCode, 200);
        assert.equal(second.body.status, 'duplicate');

        const recAfterSecond = store.getRecord('customer', 'cust-1');
        const auditCountAfterSecond = store.getAuditLogs('customer', 'cust-1').length;

        assert.equal(recAfterSecond?.version, versionAfterFirst);
        assert.equal(auditCountAfterSecond, auditCountAfterFirst);

        return `1st delivery=${first.body.status}, 2nd delivery=${second.body.status}, version stayed v${versionAfterFirst}`;
      }),
    );

    // -----------------------------------------------------------------------
    // Case 3: Older timestamp for phone arrives after a newer one
    // -----------------------------------------------------------------------
    results.push(
      await runCase(
        3,
        'Older timestamp for phone arrives after a newer one — current value stays, older edit in audit log',
        async () => {
          const newerTs = new Date(Date.now() + 5_000).toISOString();
          sf.simulateSalesforceEdit({
            entityType: 'customer',
            sfId: cust1SfId,
            actorId: 'sales-rep-3',
            occurredAt: newerTs,
            fields: { phone: '+1-555-0222' },
          });
          await sf.waitForPendingWebhooks();

          const afterNewer = store.getRecord('customer', 'cust-1');
          assert.equal(afterNewer?.fields.phone, '+1-555-0222');

          // Now deliver a late webhook with an OLDER occurredAt
          const olderTs = new Date(Date.now() - 60_000).toISOString();
          const stalePayload: WebhookPayload = {
            eventId: 'evt-out-of-order-001',
            entityType: 'customer',
            sfId: cust1SfId,
            occurredAt: olderTs,
            actorId: 'sales-rep-legacy',
            changedFields: { phone: '+1-555-0001' },
          };

          const staleResp = await postSignedWebhook(webhookUrl, stalePayload, WEBHOOK_SECRET);
          assert.equal(staleResp.statusCode, 200);
          assert.equal(staleResp.body.status, 'stale_out_of_order');

          const afterStale = store.getRecord('customer', 'cust-1');
          assert.equal(
            afterStale?.fields.phone,
            '+1-555-0222',
            'Newer phone value must not be overwritten',
          );

          const staleAudit = store
            .getAuditLogs('customer', 'cust-1')
            .find((l) => l.correlationId === 'evt-out-of-order-001');
          assert.ok(staleAudit, 'Out-of-order event must still be recorded in auditLogs');
          assert.equal(staleAudit.changedFields.phone?.applied, false);
          assert.equal(staleAudit.changedFields.phone?.reason, 'stale_out_of_order');
          assert.equal(staleAudit.changedFields.phone?.newValue, '+1-555-0001');

          return `Current phone kept (${String(afterStale?.fields.phone)}), stale value (+1-555-0001) logged in auditLogs with applied=false`;
        },
      ),
    );

    // -----------------------------------------------------------------------
    // Case 4: Portal update echoed back as webhook — ignored, zero extra calls
    // -----------------------------------------------------------------------
    results.push(
      await runCase(
        4,
        'Portal update echoed back from Fake Salesforce — ignored, zero extra outbound calls',
        async () => {
          const sfRequestsBefore = sf.getStats().totalRequests;
          const outboxBefore = store.getOutboxJobs().length;
          const auditBefore = store.getAuditLogs('customer', 'cust-1').length;

          worker.savePortalEdit({
            entityType: 'customer',
            id: 'cust-1',
            actorId: 'ops-user-2',
            updates: { name: 'Acme Corporation' },
          });

          await worker.drain();
          // FakeSalesforce automatically schedules & sends the webhook echo back to WebhookHandler
          await sf.waitForPendingWebhooks();

          const sfRequestsDelta = sf.getStats().totalRequests - sfRequestsBefore;
          const outboxDelta = store.getOutboxJobs().length - outboxBefore;
          const auditDelta = store.getAuditLogs('customer', 'cust-1').length - auditBefore;

          assert.equal(sfRequestsDelta, 1, 'Expected exactly 1 outbound PATCH, no bounced calls');
          assert.equal(outboxDelta, 1, 'Echo must not create any new outbox job');
          assert.equal(auditDelta, 1, 'Echo must not create a duplicate audit entry');

          // Also verify fallback echo protection when syncNonce is omitted & actorId is a shared user
          const fallbackEchoResp = await postSignedWebhook(
            webhookUrl,
            {
              eventId: 'evt-shared-actor-echo-001',
              entityType: 'customer',
              sfId: cust1SfId,
              occurredAt: new Date(Date.now() + 10_000).toISOString(),
              actorId: 'shared-automation-user',
              changedFields: { name: 'Acme Corporation' },
            },
            WEBHOOK_SECRET,
          );
          assert.equal(fallbackEchoResp.body.status, 'echo_ignored');
          assert.equal(sf.getStats().totalRequests - sfRequestsBefore, 1);

          return `Outbound SF calls=${sfRequestsDelta}, new outbox jobs=${outboxDelta}, fallback shared-actor echo=${fallbackEchoResp.body.status}`;
        },
      ),
    );

    // -----------------------------------------------------------------------
    // Case 5: 503 outage -> save 8 edits -> restart store+worker -> drain <= rate limit
    // -----------------------------------------------------------------------
    results.push(
      await runCase(
        5,
        'SF 503 outage -> 8 edits saved to disk -> restart store+worker -> drains under rate limit',
        async () => {
          sf.setOutage(true);

          for (let i = 1; i <= 8; i++) {
            worker.savePortalEdit({
              entityType: 'customer',
              id: `outage-cust-${i}`,
              actorId: 'ops-outage-user',
              updates: {
                name: `Outage Customer ${i}`,
                phone: `+1-555-100${i}`,
              },
            });
          }

          // Let worker attempt & hit 503 so backoff/retry + disk persistence are exercised
          await new Promise((resolve) => setTimeout(resolve, 350));

          // Simulate process shutdown / kill
          await worker.stop();

          assert.ok(fs.existsSync(DB_PATH), 'db.json must exist on disk');

          // Recreate fresh JsonStore and SyncWorker strictly from disk
          const restartedStore = new JsonStore(DB_PATH);
          const pendingBeforeRecovery = restartedStore
            .getOutboxJobs()
            .filter((j) => j.status === 'pending' || j.status === 'retry');
          assert.equal(
            pendingBeforeRecovery.length,
            8,
            'All 8 outbox jobs must survive process restart on disk',
          );

          const restartedWorker = new SyncWorker({
            store: restartedStore,
            salesforceBaseUrl: sfBaseUrl,
            webhookHandler: new WebhookHandler({
              store: restartedStore,
              webhookSecret: WEBHOOK_SECRET,
            }),
            rateLimitPerSec: 4,
            pollIntervalMs: 30,
            baseBackoffMs: 80,
            maxBackoffMs: 500,
            circuitBreakerThreshold: 3,
            circuitCooldownMs: 200,
          });
          worker = restartedWorker;

          // Bring Fake Salesforce back online and drain under 5 req/sec limit
          sf.setOutage(false);
          const drainStartMs = Date.now();
          restartedWorker.start();
          await restartedWorker.drain(15_000);
          const drainElapsedMs = Date.now() - drainStartMs;
          await sf.waitForPendingWebhooks();
          restartedStore.reload();

          const remainingActive = restartedStore
            .getOutboxJobs()
            .filter((j) => j.status !== 'done');
          assert.equal(remainingActive.length, 0, 'All outbox jobs must finish as done');

          for (let i = 1; i <= 8; i++) {
            const rec = restartedStore.getRecord('customer', `outage-cust-${i}`);
            assert.ok(rec?.sfId, `outage-cust-${i} must have sfId after drain`);
            const sfRec = sf.getRecord(rec.sfId);
            assert.equal(sfRec?.fields.name, `Outage Customer ${i}`);
          }

          assert.equal(
            sf.getStats().totalRateLimited,
            0,
            'Token-bucket limiter (4 req/sec) should avoid 429s under SF 5 req/sec limit',
          );

          return `8/8 jobs survived restart on disk and drained in ${drainElapsedMs}ms (429s=${sf.getStats().totalRateLimited})`;
        },
      ),
    );
  } finally {
    await worker.stop();
    await sf.stop();
    await webhookHandler.stop();
  }

  console.log('');
  const passed = results.filter(Boolean).length;
  console.log(`Summary: ${passed}/${results.length} cases passed.`);
  if (passed !== results.length) {
    process.exitCode = 1;
  }
}

void main();
