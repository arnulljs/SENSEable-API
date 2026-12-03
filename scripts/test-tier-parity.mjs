// test-tier-parity.mjs ─ proves the on-site (edge) API answers exactly like the
// cloud API for organization configuration, and never shows one organization
// another's data. Runs against a THROWAWAY database and a running edge server:
//
//   EDGE=http://localhost:4100 \
//   DATABASE_URL_OWNER=postgres://senseable_owner:...@127.0.0.1:5432/senseable \
//   DATABASE_URL=postgres://senseable_app:...@127.0.0.1:5432/senseable \
//   WEB_REPO=../SENSEable  node scripts/test-tier-parity.mjs
//
// The database must hold the two organizations from db/test_fixture.sql
// (aquatech with mqtt_tid tenant-123, llba with mqtt_tid llba-1). It writes rows,
// so never point it at Supabase or the real on-site database.
//
// "Cloud" answers come from the cloud's own read functions (SENSEable
// api/_read.js) run against the same database inside the same RLS scope the
// Vercel functions use, so a difference is a difference in the code.
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import pg from 'pg';

const EDGE = process.env.EDGE ?? 'http://localhost:4100';
const WEB = path.resolve(process.env.WEB_REPO ?? '../SENSEable');
const OWNER = process.env.DATABASE_URL_OWNER;
if (!OWNER) { console.error('DATABASE_URL_OWNER is required (a throwaway test database)'); process.exit(2); }

const cloud = await import(pathToFileURL(path.join(WEB, 'api', '_read.js')).href);
const db = new pg.Pool({ connectionString: OWNER });
// The cloud's reads run as the app role (RLS applies), like the Vercel functions.
const app = new pg.Pool({ connectionString: process.env.DATABASE_URL ?? OWNER });

let pass = 0, fail = 0;
const ok = (c, msg, got) => {
  if (c) { pass += 1; console.log(`  PASS  ${msg}`); }
  else { fail += 1; console.log(`  FAIL  ${msg}${got !== undefined ? `\n        got: ${JSON.stringify(got)}` : ''}`); }
};

async function api(method, p, { tenant, body } = {}) {
  const headers = { 'Content-Type': 'application/json' };
  if (tenant) headers['x-tenant-id'] = tenant;
  const r = await fetch(`${EDGE}/api${p}`, { method, headers, body: body == null ? undefined : JSON.stringify(body) });
  let json = null; try { json = await r.json(); } catch { /* empty */ }
  return { status: r.status, body: json };
}

// The cloud's read, scoped exactly as withTenantScope scopes it.
async function cloudRead(fn, slug) {
  const t = await tid(slug);
  const c = await app.connect();
  try {
    await c.query('BEGIN');
    await c.query("SELECT set_config('app.current_tenant', $1, true)", [t]);
    const out = await cloud[fn](c, { tenantSlug: slug });
    await c.query('ROLLBACK');
    return out;
  } finally { c.release(); }
}
const same = async (route, fn, slug) => {
  const e = await api('GET', `/${route}`, { tenant: slug });
  const cl = await cloudRead(fn, slug);
  ok(e.status === 200 && JSON.stringify(e.body) === JSON.stringify(cl),
     `${route} (${slug}): edge answer is identical to the cloud's`, { edge: e.body, cloud: cl });
};

const sql = (q, p = []) => db.query(q, p).then((r) => r.rows);
const tid = async (slug) => (await sql('SELECT tenant_id FROM tenants WHERE slug=$1', [slug]))[0].tenant_id;

// Start from a known state (throwaway database: the configuration tables of
// both test organizations are emptied).
for (const t of ['calibration_formulas', 'sensor_profiles', 'notifications', 'map_profiles', 'map_sensors']) {
  await sql(`DELETE FROM ${t} WHERE tenant_id IN (SELECT tenant_id FROM tenants WHERE slug IN ('aquatech','llba'))`);
}

console.log('── hardware for AquaTech only ─────────────────────────────────────');
const NID = `NODE-${Math.random().toString(16).slice(2, 8).toUpperCase()}`;
const tlm = { t: 'tlm', v: 1, tid: 'tenant-123', nid: NID, ts: Date.now() / 1000,
              adc: [{ a: '0x48', p: [[0, 12000, 0], [1, 9000, 0]] }] };
const ing = await api('POST', '/ingest/telemetry', { body: tlm });
ok(ing.status === 200, 'telemetry provisions an AquaTech node', ing.body);
const DEV = `aquatech:${NID}`;

console.log('── every organization read fails closed without a tenant ─────────');
for (const r of ['devices', 'formulas', 'sensor-profiles', 'notifications', 'map-sensors', 'map-profiles', 'commands', 'actuations']) {
  const x = await api('GET', `/${r}`);
  ok(x.status === 400, `GET /${r} with no organization → 400`, x.status);
}

console.log('── isolation: a new organization sees nothing of AquaTech ────────');
await sql(`INSERT INTO calibration_formulas(tenant_id,label,expression) VALUES ($1,'aqua-only','x*2')
           ON CONFLICT DO NOTHING`, [await tid('aquatech')]);
await sql(`INSERT INTO sensor_profiles(tenant_id,name,label,unit,range_min,range_max,safe_min,safe_max)
           VALUES ($1,'aqua-profile','DO','mg/L',0,20,6,9) ON CONFLICT DO NOTHING`, [await tid('aquatech')]);
await sql(`INSERT INTO notifications(tenant_id,type,title,message) VALUES ($1,'warning','aqua alert','x')`, [await tid('aquatech')]);
const lf = await api('GET', '/formulas', { tenant: 'llba' });
ok(lf.status === 200 && lf.body.length === 0, 'llba formulas: empty (AquaTech formula not shown)', lf.body);
const lp = await api('GET', '/sensor-profiles', { tenant: 'llba' });
ok(lp.status === 200 && lp.body.length === 0, 'llba sensor profiles: empty', lp.body);
const ln = await api('GET', '/notifications', { tenant: 'llba' });
ok(ln.status === 200 && ln.body.length === 0, 'llba notifications: empty', ln.body);
const ld = await api('GET', '/devices', { tenant: 'llba' });
ok(ld.status === 200 && ld.body.length === 0, 'llba devices: empty', ld.body);
const xr = await api('PATCH', `/devices/${encodeURIComponent(DEV)}`, { tenant: 'llba', body: { name: 'hijack' } });
ok(xr.status === 404, 'llba cannot rename an AquaTech node (404)', xr);
const xc = await api('POST', '/commands', { tenant: 'llba', body: { deviceId: DEV, action: 'actuate', port: 1, mode: 'bin', state: 1 } });
ok(xc.status === 404, 'llba cannot command an AquaTech node (404)', xc);
const xa = await api('POST', '/notifications/read-all', { tenant: 'llba' });
const aquaUnread = await sql(`SELECT count(*)::int n FROM notifications WHERE NOT is_read AND tenant_id=$1`, [await tid('aquatech')]);
ok(xa.status === 201 && aquaUnread[0].n === 1, "llba 'mark all read' leaves AquaTech's notifications unread", { xa, aquaUnread });
const aquaId = (await sql(`SELECT notification_id AS id FROM notifications WHERE tenant_id=$1 LIMIT 1`, [await tid('aquatech')]))[0].id;
const xd = await api('POST', '/notifications/bulk', { tenant: 'llba', body: { ids: [aquaId], action: 'delete' } });
const aquaLeft = await sql(`SELECT deleted_at FROM notifications WHERE notification_id=$1`, [aquaId]);
ok(xd.body?.changed === 0 && aquaLeft[0].deleted_at === null, "llba cannot delete AquaTech's notification", { xd, aquaLeft });
const badIds = await api('POST', '/notifications/bulk', { tenant: 'aquatech', body: { ids: ['x'], action: 'delete' } });
const badAction = await api('POST', '/notifications/bulk', { tenant: 'aquatech', body: { ids: [aquaId], action: 'drop' } });
ok(badIds.status === 400 && badAction.status === 400, 'bulk refuses bad ids and unknown actions (400)', [badIds.status, badAction.status]);

console.log('── delete and mark read from the Notifications page ──────────────');
{
  const t = await tid('aquatech');
  const ids = (await sql(`INSERT INTO notifications(tenant_id,type,title,message) VALUES ($1,'fault','del-a','x'),($1,'info','del-b','x') RETURNING notification_id AS id`, [t])).map((r) => String(r.id));
  const r1 = await api('POST', '/notifications/bulk', { tenant: 'aquatech', body: { ids: [ids[1]], action: 'read' } });
  const r2 = await api('POST', '/notifications/bulk', { tenant: 'aquatech', body: { ids: [ids[0]], action: 'delete' } });
  const edgeList = (await api('GET', '/notifications', { tenant: 'aquatech' })).body;
  const cloudList = await cloudRead('readNotifications', 'aquatech');
  ok(r1.body?.changed === 1 && r2.body?.changed === 1, 'bulk read and bulk delete each change one row', [r1.body, r2.body]);
  ok(!edgeList.some((n) => n.id === ids[0]) && !cloudList.some((n) => n.id === ids[0]), 'a deleted notification is gone from both tiers\' lists');
  ok(edgeList.find((n) => n.id === ids[1])?.read === true && Number.isFinite(edgeList.find((n) => n.id === ids[1])?.createdAt),
    'marked read, and carries createdAt for filtering', edgeList.find((n) => n.id === ids[1]));
}

console.log('── a row written by the other tier (sync) shows up immediately ────');
await sql(`INSERT INTO calibration_formulas(tenant_id,label,expression) VALUES ($1,'from-cloud','x+1')`, [await tid('llba')]);
const lf2 = await api('GET', '/formulas', { tenant: 'llba' });
ok(lf2.body?.some((f) => f.label === 'from-cloud'), 'formula inserted behind the server is listed without a restart', lf2.body);

console.log('── writes that used to be missing or different on the edge ──────');
const c1 = await api('POST', '/formulas', { tenant: 'llba', body: { label: 'dup', formula: 'x*1', calibration: { method: '2-point', points: [{ unit: 1, raw_adc: 10 }, { unit: 2, raw_adc: 20 }], r2: 1 } } });
const c2 = await api('POST', '/formulas', { tenant: 'llba', body: { label: 'dup', formula: 'x*3' } });
const dups = (await api('GET', '/formulas', { tenant: 'llba' })).body.filter((f) => f.label === 'dup');
ok(c1.status === 201 && c2.status === 201 && dups.length === 1 && dups[0].formula === 'x*3',
   're-saving a label replaces it (cloud upsert), no 500', { c1, c2, dups });
ok(c1.body?.calibration?.method === '2-point', 'calibration record (how it was obtained) is stored, as on the cloud', c1.body);

const sp = await api('POST', '/sensor-profiles', { tenant: 'llba', body: { name: 'Temp', label: 'Temperature', unit: 'C', rangeMin: 0, rangeMax: 50, safeMin: 25, safeMax: 32 } });
ok(sp.status === 201 && sp.body?.id, 'POST /sensor-profiles exists on the edge', sp);
const spd = await api('DELETE', `/sensor-profiles/${sp.body?.id}`, { tenant: 'llba' });
ok(spd.status === 200, 'DELETE /sensor-profiles/:id exists on the edge', spd);

const pc = await api('PATCH', `/devices/${encodeURIComponent(DEV)}/modules/0x48/ports/A0`, { tenant: 'aquatech', body: { label: 'Dissolved Oxygen', unit: 'mg/L', rangeMin: 0, rangeMax: 20, safeMin: 6, safeMax: 9 } });
ok(pc.status === 200, 'PATCH port settings (Edit Sensor) exists on the edge', pc);
const port = (await api('GET', '/devices', { tenant: 'aquatech' })).body.find((d) => d.id === DEV)?.modules[0]?.ports.find((p) => p.id === 'A0');
ok(port?.label === 'Dissolved Oxygen' && port?.safeMax === 9, 'the edited settings reach the live device view at once', port);

await api('POST', '/formulas', { tenant: 'aquatech', body: { label: 'aq', formula: 'x*0.5' } });
const af = await api('PUT', `/devices/${encodeURIComponent(DEV)}/modules/0x48/ports/A0/formula`, { tenant: 'aquatech', body: { formulaLabel: 'aq' } });
const port2 = (await api('GET', '/devices', { tenant: 'aquatech' })).body.find((d) => d.id === DEV)?.modules[0]?.ports.find((p) => p.id === 'A0');
ok(af.status === 200 && port2?.formulaLabel === 'aq', 'assigning a formula reaches the live device view at once', { af, port2 });
const bad = await api('PUT', `/devices/${encodeURIComponent(DEV)}/modules/0x48/ports/A1/formula`, { tenant: 'aquatech', body: { formulaLabel: 'from-cloud' } });
ok(bad.status === 404, "AquaTech cannot assign llba's formula", bad);

console.log('── map profiles: stored per organization, shared by both sites ──');
const mp = await api('PUT', '/map-profiles', { tenant: 'llba', body: { name: 'Pond A', layout: { sensors: [], shapes: [{ id: 'r1', type: 'rect' }] } } });
ok(mp.status === 200 && mp.body?.id, 'PUT /map-profiles saves a layout', mp);
const mp2 = await api('PUT', '/map-profiles', { tenant: 'llba', body: { name: 'Pond A', layout: { sensors: [], shapes: [] } } });
const mps = (await api('GET', '/map-profiles', { tenant: 'llba' })).body;
ok(mp2.status === 200 && mps.length === 1 && mps[0].layout.shapes.length === 0, 'saving the same name replaces it', mps);
ok((await api('GET', '/map-profiles', { tenant: 'aquatech' })).body.length === 0, "AquaTech does not see llba's map profiles");
const badLayout = await api('PUT', '/map-profiles', { tenant: 'llba', body: { name: 'x', layout: [] } });
ok(badLayout.status === 400, 'a malformed layout is refused (400)', badLayout);
const mpd = await api('DELETE', `/map-profiles/${mps[0]?.id}`, { tenant: 'llba' });
ok(mpd.status === 200 && (await api('GET', '/map-profiles', { tenant: 'llba' })).body.length === 0, 'DELETE /map-profiles/:id removes it', mpd);

const ms = await api('PUT', '/map-sensors', { tenant: 'aquatech', body: [{ deviceId: DEV, moduleId: '0x48', portId: 'A0', x: 10, y: 20 }] });
ok(ms.status === 200 && ms.body.length === 1, 'map placement saved', ms);
const msClear = await api('PUT', '/map-sensors', { tenant: 'aquatech', body: [] });
ok(msClear.status === 200 && msClear.body.length === 0, 'an empty map clears placements (as on the cloud)', msClear);

console.log('── byte-for-byte parity with the cloud read functions ───────────');
await api('PUT', '/map-profiles', { tenant: 'llba', body: { name: 'Parity', layout: { sensors: [], shapes: [] } } });
for (const slug of ['aquatech', 'llba']) {
  await same('formulas', 'readFormulas', slug);
  await same('sensor-profiles', 'readSensorProfiles', slug);
  await same('notifications', 'readNotifications', slug);
  await same('map-sensors', 'readMapSensors', slug);
  await same('map-profiles', 'readMapProfiles', slug);
}

console.log('── PWM duty correction (guide 2026-12-02) ────────────────────────');
const st = await api('GET', '/settings', { tenant: 'aquatech' });
ok(st.status === 200 && st.body?.driverDelayUs === 327, 'GET /settings gives the driver delay (327 µs)', st);
ok(JSON.stringify(st.body) === JSON.stringify(await cloudRead('readSettings', 'aquatech')), 'settings: edge answer is identical to the cloud\'s');
const dv = (await api('GET', '/devices', { tenant: 'aquatech' })).body.find((d) => d.id === DEV);
if (dv?.actuators?.length) {
  const act = dv.actuators[0].id;
  const cmd = await api('POST', '/commands', { tenant: 'aquatech', body: { deviceId: DEV, action: 'actuate', actuatorId: act, mode: 'pwm', level: 50, freq: 100, dur: 0, driverDelayUs: 0 } });
  ok(cmd.status === 201 && cmd.body?.envelope?.duty === 120 && cmd.body.envelope.freq === 100 && cmd.body.levelPct === 50,
    '50 % at 100 Hz is sent as duty 120 with freq 100 (a delay in the request is ignored)', cmd.body?.envelope);
  const row = (await sql('SELECT level_pct, payload FROM commands WHERE cid = $1', [cmd.body?.cid]))[0];
  ok(Number(row?.level_pct) === 50 && row?.payload?.duty === 120, 'the command row keeps the requested level and the duty sent', row);
  const a = (await api('GET', '/devices', { tenant: 'aquatech' })).body.find((d) => d.id === DEV).actuators.find((x) => x.id === act);
  ok(a?.levelPct === 50 && a?.duty === 120 && a?.freq === 100, 'the output shows level 50 %, duty 120 at 100 Hz at once', a);
  const h = (await api('GET', `/actuations?device=${encodeURIComponent(DEV)}&limit=5`, { tenant: 'aquatech' })).body?.actuations?.find((r) => r.cid === cmd.body?.cid);
  ok(h?.levelPct === 50 && h?.freq === 100 && h?.duty === 120, 'actuation history shows level, frequency and duty sent', h);
  for (const [body, re, m] of [
    [{ mode: 'pwm', duty: 128, freq: 100 }, /output level in percent/, 'a raw duty is refused (400)'],
    [{ mode: 'pwm', level: 50 }, /Frequency must be/, 'a PWM command without freq is refused (400)'],
  ]) {
    const r = await api('POST', '/commands', { tenant: 'aquatech', body: { deviceId: DEV, action: 'actuate', actuatorId: act, dur: 0, ...body } });
    ok(r.status === 400 && re.test(r.body?.error ?? ''), m, r);
  }
  // Outside the usable range the level is clamped, never sent as asked (cap spec 2026-12-03).
  for (const [level, freq, want, duty] of [[95, 500, 91, 191], [5, 200, 7, 1]]) {
    const r = await api('POST', '/commands', { tenant: 'aquatech', body: { deviceId: DEV, action: 'actuate', actuatorId: act, mode: 'pwm', level, freq, dur: 0 } });
    const got = (await api('GET', '/devices', { tenant: 'aquatech' })).body?.find?.((d) => d.id === DEV)?.actuators?.find((x) => x.id === act);
    ok(r.status === 201 && r.body?.envelope?.duty === duty && got?.levelPct === want,
      `${level}% at ${freq} Hz is clamped to ${want}% (duty ${duty}) and shown as ${want}%`, [r.status, r.body?.envelope?.duty, got?.levelPct]);
  }
  const stop = await api('POST', '/commands', { tenant: 'aquatech', body: { deviceId: DEV, action: 'actuate', actuatorId: act, mode: 'pwm', state: 0, level: 0, freq: 100, dur: 0 } });
  ok(stop.status === 201 && stop.body.envelope.duty === 0 && stop.body.envelope.state === 0, 'stop sends duty 0 with the state:0 guard', stop.body?.envelope);
  const bin = await api('POST', '/commands', { tenant: 'aquatech', body: { deviceId: DEV, action: 'actuate', actuatorId: act, mode: 'bin', state: 1, dur: 0 } });
  ok(bin.status === 201 && bin.body.envelope.duty === undefined && bin.body.envelope.freq === undefined, 'binary: no correction, no duty, no freq', bin.body?.envelope);
} else console.log('  SKIP  no actuator in the edge cache (provisioned after boot)');

await db.end(); await app.end();
console.log(`\n${fail ? 'FAIL' : 'PASS'}  ${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
