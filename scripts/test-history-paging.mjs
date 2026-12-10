// test-history-paging.mjs ─ paged readings and actuation history (2026-12-10).
// Pages must tile the whole history exactly: no row twice, none skipped,
// newest first, and the total must match. Both tiers' actuation reads, and the
// cloud readings read (the edge copy in routes.js is identical; drift-check).
//
//   DATABASE_URL=…/x_test DATABASE_URL_OWNER=…/x_test node scripts/test-history-paging.mjs
const owner = process.env.DATABASE_URL_OWNER ?? '';
if (!/_test(\?|$)/.test(owner) || !/_test(\?|$)/.test(process.env.DATABASE_URL ?? '')) {
  console.error('refusing: DATABASE_URL and DATABASE_URL_OWNER must both point at a *_test database');
  process.exit(2);
}
process.env.AUTO_PROVISION = 'true';
process.env.MQTT_URL = '';

import path from 'node:path';
import { pathToFileURL } from 'node:url';
const { adminPool, withTenant, drainWrites } = await import('../db/pool.js');
const { store, hydrate, recordCommand } = await import('../src/store.js');
const { ingestTelemetry } = await import('../src/ingest.js');
const edge = await import('../src/actuations.js');
const web = path.resolve(process.env.WEB_REPO ?? '../SENSEable');
const cloud = await import(pathToFileURL(path.join(web, 'api', '_read.js')).href);

let pass = 0, fail = 0;
const ok = (c, m, got) => { if (c) pass += 1; else { fail += 1; console.log(`  FAIL  ${m}  got: ${JSON.stringify(got)}`); } };

await hydrate();
const nid = `NODE-${Math.random().toString(16).slice(2, 8).toUpperCase()}`;
await ingestTelemetry({ t: 'tlm', v: 1, tid: 'tenant-123', nid, ts: Date.now() / 1000, adc: [{ a: '0x48', p: [[0, 1000, 0]] }] });
await drainWrites?.(); await new Promise((r) => setTimeout(r, 300));
const node = store.devices.find((d) => d.nodeId === nid);
const devId = `aquatech:${nid}`;
const { rows: [{ port_id: portId }] } = await adminPool.query(
  `SELECT p.port_id FROM ports p JOIN modules m USING (module_id) JOIN devices d USING (device_id)
    WHERE d.node_id = $1 AND p.port_code = 'A0'`, [nid]);

// 57 readings, one a minute, so pages of 25 end with a short one.
await adminPool.query(
  `INSERT INTO readings (port_id, tenant_id, ts, raw_adc, value, status, origin)
   SELECT $1, $2, now() - (g || ' minutes')::interval, g, g, 'Normal', CASE WHEN g % 2 = 0 THEN 'local' ELSE 'cloud' END
     FROM generate_series(1, 57) g
   ON CONFLICT DO NOTHING`, [portId, node._tenantUuid]);
const { rows: [{ n: stored }] } = await adminPool.query('SELECT count(*)::int AS n FROM readings WHERE port_id = $1', [portId]);

const seen = [];
for (let off = 0; ; off += 25) {
  const p = await cloud.readReadings(adminPool, { tenantSlug: 'aquatech', device: devId, module: '0x48', port: 'A0', limit: 25, offset: off });
  if (off === 0) ok(p.total === stored, `readings total = ${stored}`, p.total);
  if (!p.readings.length) break;
  seen.push(...p.readings.map((r) => r.timestamp));
}
ok(seen.length === stored && new Set(seen).size === stored, 'readings pages tile the history exactly once', seen.length);
ok(seen.every((t, i) => i === 0 || t <= seen[i - 1]), 'readings pages are newest first', seen.slice(0, 3));
const exp = await cloud.readReadings(adminPool, { tenantSlug: 'aquatech', device: devId, module: '0x48', port: 'A0', since: new Date(0).toISOString() });
ok(exp.count === stored && exp.readings[0].timestamp < exp.readings.at(-1).timestamp && exp.total === undefined,
  'export mode (no limit) is unchanged: all rows, oldest first', [exp.count, exp.total]);
let refused = false;
try { await cloud.readReadings(adminPool, { device: devId, module: '0x48', port: 'A0', limit: 501 }); } catch (e) { refused = e.status === 400; }
ok(refused, 'a page larger than 500 is refused (400)');

// 13 actuate commands → pages of 5.
for (let i = 0; i < 13; i += 1) {
  await recordCommand(node, { t: 'cmd', v: 1, cid: `pg-${nid}-${i}`, action: 'actuate', port: 1, mode: 'bin', state: 1, dur: 0 }, {});
  await new Promise((r) => setTimeout(r, 5));
}
for (const [name, read] of [['edge', edge.readActuations], ['cloud', cloud.readActuations]]) {
  const cids = [];
  let total = null;
  for (let off = 0; off < 40; off += 5) {
    const p = await withTenant(node._tenantUuid, (c) => read(c, { device: devId, limit: 5, offset: off }));
    total ??= p.total;
    cids.push(...p.actuations.map((a) => a.cid));
    if (p.actuations.length < 5) break;
  }
  ok(total === 13 && cids.length === 13 && new Set(cids).size === 13, `${name}: actuation pages tile all 13 commands, total 13`, [total, cids.length]);
  ok(cids[0] === `pg-${nid}-12`, `${name}: newest command first`, cids[0]);
}

await adminPool.query('DELETE FROM devices WHERE node_id = $1', [nid]);
await adminPool.end?.();
console.log(`\n${fail ? 'FAIL' : 'PASS'}  ${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
