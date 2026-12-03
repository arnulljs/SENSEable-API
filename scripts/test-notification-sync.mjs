// test-notification-sync.mjs ─ read and deleted state of notifications crosses
// between the tiers in both directions (scripts/sync.js, migration 034).
//
// Needs two databases with the same tenants, standing in for the laptop and
// the cloud. NOT the real cloud: this writes test rows into both.
//
//   LOCAL_URL=postgres://owner@host/a CLOUD_URL=postgres://owner@host/b \
//     node scripts/test-notification-sync.mjs
import { spawnSync } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';

const { LOCAL_URL, CLOUD_URL } = process.env;
if (!LOCAL_URL || !CLOUD_URL || LOCAL_URL === CLOUD_URL) {
  console.error('set LOCAL_URL and CLOUD_URL to two different test databases');
  process.exit(2);
}
const SYNC = path.join(path.dirname(fileURLToPath(import.meta.url)), 'sync.js');
const local = new pg.Pool({ connectionString: LOCAL_URL });
const cloud = new pg.Pool({ connectionString: CLOUD_URL });
let pass = 0, fail = 0;
const ok = (c, m, got) => { if (c) pass += 1; else { fail += 1; console.log(`  FAIL  ${m}${got !== undefined ? `  got: ${JSON.stringify(got)}` : ''}`); } };

const sync = () => {
  const r = spawnSync(process.execPath, [SYNC, '--once'], {
    env: { ...process.env, DATABASE_URL_OWNER: LOCAL_URL, CLOUD_DATABASE_URL_OWNER: CLOUD_URL, SYNC_BATCH_SIZE: '50' },
    encoding: 'utf8',
  });
  return r.stdout + r.stderr;
};

const tag = `nstest-${Date.now()}`;
const { rows: [{ tenant_id: tid }] } = await local.query('SELECT tenant_id FROM tenants ORDER BY slug LIMIT 1');
// The same rows on both tiers, as the queue sync leaves them.
async function seed(n) {
  const { rows } = await local.query(
    `INSERT INTO notifications (tenant_id, type, title, message, synced)
     SELECT $1, 'info', $2 || '-' || g, 'test', true FROM generate_series(1, $3) g
     RETURNING event_uid::text AS u, title`, [tid, tag, n]);
  for (const r of rows) {
    await cloud.query(
      `INSERT INTO notifications (tenant_id, type, title, message, synced, event_uid)
       VALUES ($1, 'info', $2, 'test', true, $3)`, [tid, r.title, r.u]);
  }
  return rows.map((r) => r.u);
}
const state = async (db, u) => (await db.query(
  'SELECT is_read AS r, deleted_at IS NOT NULL AS d FROM notifications WHERE event_uid = $1', [u])).rows[0];

const [readHere, deletedThere, untouched] = await seed(3);
const bulk = await seed(120);           // more than two batches of 50

await local.query('UPDATE notifications SET is_read = true WHERE event_uid = $1', [readHere]);
await cloud.query('UPDATE notifications SET deleted_at = now(), is_read = true WHERE event_uid = $1', [deletedThere]);
// "Mark all as read": one statement, so every row gets the same updated_at.
await local.query('UPDATE notifications SET is_read = true WHERE event_uid = ANY($1::uuid[])', [bulk]);

const out1 = sync();
ok(/notification read\/deleted/.test(out1), 'first pass reports notification state moving', out1.slice(-600));
ok((await state(cloud, readHere))?.r === true, 'read on the laptop → read in the cloud');
const there = await state(local, deletedThere);
ok(there?.d === true && there?.r === true, 'deleted in the cloud → deleted on the laptop', there);
const u = await state(cloud, untouched), l = await state(local, untouched);
ok(!u.r && !u.d && !l.r && !l.d, 'an untouched notification stays unread on both');
const { rows: [{ n }] } = await cloud.query(
  'SELECT count(*)::int AS n FROM notifications WHERE event_uid = ANY($1::uuid[]) AND is_read', [bulk]);
ok(n === bulk.length, `all ${bulk.length} rows of one "mark all" reach the cloud across batch boundaries`, n);

// Older copies never undo anything: un-read the row locally by hand, the next
// pass must not push "unread" up (state only moves forward).
await local.query('UPDATE notifications SET is_read = false WHERE event_uid = $1', [untouched]);
sync();
const out3 = sync();
ok(!/notification read\/deleted/.test(out3), 'no echo: a later pass has nothing left to move', out3.slice(-600));
ok((await state(cloud, deletedThere))?.d === true && (await state(local, readHere))?.r === true, 'state stays put after repeated passes');

for (const db of [local, cloud]) await db.query('DELETE FROM notifications WHERE title LIKE $1', [`${tag}-%`]);
await local.end(); await cloud.end();
console.log(`\n${fail ? 'FAIL' : 'PASS'}  ${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
