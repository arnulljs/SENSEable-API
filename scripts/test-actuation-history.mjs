// test-actuation-history.mjs ─ end-to-end robustness test of the actuation
// history (migration 029) against a THROWAWAY database. It seeds two
// organizations, issues commands through the real store/ingest code (the same
// code the Lambda bridge and the edge run), feeds acks in every order the
// network can produce, and checks what actuation_history() reports.
//
//   DATABASE_URL_OWNER=postgres://senseable_owner:…@localhost/senseable_test \
//   DATABASE_URL=postgres://senseable_app:…@localhost/senseable_test \
//   node scripts/test-actuation-history.mjs
//
// Refuses to run unless the database name ends in "_test": it deletes data.
const owner = process.env.DATABASE_URL_OWNER ?? '';
if (!/\/[^/?]+_test(\?|$)/.test(owner) || !/_test(\?|$)/.test(process.env.DATABASE_URL ?? '')) {
  console.error('refusing: DATABASE_URL and DATABASE_URL_OWNER must point at a database named *_test');
  process.exit(2);
}
process.env.AUTO_PROVISION = 'false';
process.env.MQTT_URL = '';            // never publish anything

const { adminPool, pool, withTenant, drainWrites } = await import('../db/pool.js');
const { store, hydrate, recordCommand, setActuatorAck, refreshConfig } = await import('../src/store.js');
const { ingestAck } = await import('../src/ingest.js');
const { buildCommand } = await import('../src/commands.js');
const { readActuations } = await import('../src/actuations.js');

let pass = 0, fail = 0;
const results = [];
function check(name, cond, detail = '') {
  results.push({ name, ok: Boolean(cond), detail });
  if (cond) pass += 1; else { fail += 1; console.log(`  FAIL ${name} ${detail}`); }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ── Seed ────────────────────────────────────────────────────────────────────
await adminPool.query('DELETE FROM tenants WHERE slug IN ($1, $2)', ['acta-test', 'actb-test']);
const mkTenant = async (slug, tid) => (await adminPool.query(
  `INSERT INTO tenants (slug, org_code, name, mqtt_tid) VALUES ($1, $2, $3, $4) RETURNING tenant_id`,
  [slug, `${slug.toUpperCase()}-1`, slug, tid])).rows[0].tenant_id;
const tA = await mkTenant('acta-test', 'acta-0001');
const tB = await mkTenant('actb-test', 'actb-0001');
const mkDevice = async (tenant, nid) => {
  const id = (await adminPool.query(
    `INSERT INTO devices (tenant_id, node_id, name, status) VALUES ($1, $2, $3, 'online') RETURNING device_id`,
    [tenant, nid, `ESP32 ${nid}`])).rows[0].device_id;
  for (let p = 1; p <= 8; p += 1) {
    await adminPool.query(
      `INSERT INTO actuators (device_id, tenant_id, actuator_code, name, port)
       VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`, [id, tenant, `out${p}`, `Output ${p}`, `OUT${p}`]);
  }
  return id;
};
await mkDevice(tA, 'NODE-TA0001');
await mkDevice(tA, 'NODE-TA0002');
await mkDevice(tB, 'NODE-TB0001');
await hydrate();
const dev = (nid) => store.devices.find((d) => d.nodeId === nid);
const A1 = dev('NODE-TA0001'), A2 = dev('NODE-TA0002'), B1 = dev('NODE-TB0001');
check('seed: devices hydrated', A1 && A2 && B1);

const ALICE = { name: 'Alice Operator', role: 'operator', via: 'cloud' };
const BOB = { name: 'Bob Designer', role: 'designer', via: 'edge' };

// PWM commands carry an output level (percent at the load) and a frequency;
// the builder corrects the duty for the driver delay (migration 032).
async function issue(d, port, out, issuer = ALICE) {
  const pwm = out.mode === 'pwm';
  const params = pwm ? { port, freq: 100, driverDelayUs: 327, minOffUs: 180, ...out } : { port, ...out };
  const env = buildCommand('actuate', { tid: store.tenants[d.tenantId].mqttTid, nid: d.nodeId }, params);
  await recordCommand(d, env, issuer, pwm ? out.level : null);
  return env.cid;
}
async function ack(d, cid, status, actMs, extra = {}) {
  const r = await ingestAck({
    t: 'ack', tid: store.tenants[d.tenantId].mqttTid, nid: d.nodeId, cid, status,
    action: 'actuate', act_ms: actMs, ...extra,
  });
  await drainWrites();
  return r;
}
const hist = async (tenantId, q = {}) => (await withTenant(tenantId, (c) => readActuations(c, q))).actuations;
const row = (rows, cid) => rows.find((r) => r.cid === cid);
const T = Date.now();

// ── A. Timed binary run that completes (node clock) ─────────────────────────
const a = await issue(A1, 1, { mode: 'bin', state: 1, dur: 10000 });
await ack(A1, a, 'started', T);
await ack(A1, a, 'completed', T + 10004);
// ── B. Held PWM run, then Stop ──────────────────────────────────────────────
const b1 = await issue(A1, 2, { mode: 'pwm', level: 50, dur: 0 }, BOB);
await ack(A1, b1, 'started', T);
await sleep(5);
const b2 = await issue(A1, 2, { mode: 'pwm', level: 0, state: 0, dur: 0 });
await ack(A1, b2, 'stopped', T + 45000);
// ── C. Timed run cut short by Stop ──────────────────────────────────────────
const c1 = await issue(A1, 3, { mode: 'bin', state: 1, dur: 30000 });
await ack(A1, c1, 'started', T);
await sleep(5);
const c2 = await issue(A1, 3, { mode: 'bin', state: 0, dur: 0 });
await ack(A1, c2, 'stopped', T + 3000);
// ── D. Timed run replaced early by a new Start, which completes ─────────────
const d1 = await issue(A1, 4, { mode: 'pwm', level: 100, dur: 30000 });
await ack(A1, d1, 'started', T);
await sleep(5);
const d2 = await issue(A1, 4, { mode: 'pwm', level: 25, dur: 5000 });
await ack(A1, d2, 'started', T + 2000);
await ack(A1, d2, 'completed', T + 7001);
// ── E. Held run replaced (new settings), then Stop ──────────────────────────
const e1 = await issue(A1, 5, { mode: 'bin', state: 1, dur: 0 });
await ack(A1, e1, 'started', T);
await sleep(5);
const e2 = await issue(A1, 5, { mode: 'bin', state: 1, dur: 0 });
await ack(A1, e2, 'started', T + 60000);
await sleep(5);
const e3 = await issue(A1, 5, { mode: 'bin', state: 0, dur: 0 });
await ack(A1, e3, 'stopped', T + 90000);
// ── F. Failed, then expired ─────────────────────────────────────────────────
const f1 = await issue(A1, 6, { mode: 'bin', state: 1, dur: 1000 });
await ack(A1, f1, 'failed', null, { details: 'output driver fault' });
await sleep(5);
const f2 = await issue(A1, 6, { mode: 'bin', state: 1, dur: 1000 });
await ack(A1, f2, 'failed', null, { details: 'Command expired (age 412 s)' });
// ── J. Node clock not synced: act_ms is ms since boot → arrival times used ──
const j = await issue(A1, 7, { mode: 'bin', state: 1, dur: 1000 });
await ack(A1, j, 'started', 12345);
await sleep(1200);
await ack(A1, j, 'completed', 13345);
// ── I. Out of order and duplicates: completed before started, repeats ───────
const i = await issue(A1, 8, { mode: 'bin', state: 1, dur: 2000 });
await ack(A1, i, 'completed', T + 2003);
const late = await ack(A1, i, 'started', T + 1);
await ack(A1, i, 'completed', T + 9999);   // duplicate: first terminal wins
await ack(A1, i, 'started', T + 5);        // duplicate started

// ── G. Never acknowledged ───────────────────────────────────────────────────
const g1 = await issue(A2, 1, { mode: 'bin', state: 1, dur: 5000 });   // delivered, silent
const g2 = await issue(A2, 2, { mode: 'bin', state: 1, dur: 5000 });   // never delivered
const g3 = await issue(A2, 3, { mode: 'bin', state: 1, dur: 5000 });   // just sent
await adminPool.query(`UPDATE commands SET created_at = now() - interval '6 minutes', published_at = now() - interval '6 minutes' WHERE cid = $1`, [g1]);
await adminPool.query(`UPDATE commands SET created_at = now() - interval '5 minutes' WHERE cid = $1`, [g2]);
// ── H. Started, no end report yet ───────────────────────────────────────────
const h1 = await issue(A2, 4, { mode: 'bin', state: 1, dur: 60000 });
await ack(A2, h1, 'started', Date.now());
const h2 = await issue(A2, 5, { mode: 'bin', state: 1, dur: 10000 });
await ack(A2, h2, 'started', Date.now() - 600000);
await adminPool.query(`UPDATE commands SET created_at = now() - interval '10 minutes', started_at = now() - interval '10 minutes' WHERE cid = $1`, [h2]);
// ── K. Unknown ack status ───────────────────────────────────────────────────
const k = await issue(A2, 6, { mode: 'bin', state: 1, dur: 1000 });
const kr = await ack(A2, k, 'exploded', Date.now());
// ── Held and running ────────────────────────────────────────────────────────
const r1 = await issue(A2, 7, { mode: 'pwm', level: 80, dur: 0 });
await ack(A2, r1, 'started', Date.now() - 1500);
await adminPool.query(`UPDATE commands SET started_at = now() - interval '1.5 seconds' WHERE cid = $1`, [r1]);
// ── Lost 'started' ack: only completed arrives ──────────────────────────────
const l = await issue(A2, 8, { mode: 'bin', state: 1, dur: 3000 });
await ack(A2, l, 'completed', T + 3000);

// ── Organization B (isolation) ──────────────────────────────────────────────
const bcid = await issue(B1, 1, { mode: 'bin', state: 1, dur: 1000 }, { name: 'Carol B', role: 'operator', via: 'cloud' });
await ack(B1, bcid, 'started', T); await ack(B1, bcid, 'completed', T + 1000);
// Org B's node quoting org A's cid must not touch org A's command.
const cross = await ingestAck({ t: 'ack', tid: 'actb-0001', nid: 'NODE-TB0001', cid: g3, status: 'completed', action: 'actuate', act_ms: T });
await drainWrites();

// ── Checks ──────────────────────────────────────────────────────────────────
const H = await hist(tA, { limit: 5000 });
const R = (cid) => row(H, cid) ?? {};

check('A timed run: completed', R(a).result === 'completed' && R(a).complete === true, JSON.stringify(R(a)));
check('A on-time from node clock = 10004 ms', R(a).ranMs === 10004 && R(a).ranSource === 'node clock', `${R(a).ranMs} ${R(a).ranSource}`);
check('A strength + request recorded', R(a).mode === 'bin' && R(a).state === 1 && R(a).requestedMs === 10000 && R(a).output === 'OUT1');
check('A who: name, role, via', R(a).issuedBy === 'Alice Operator' && R(a).issuedByRole === 'operator' && R(a).issuedVia === 'cloud');
check('A times: sent ≤ started ≤ ended', R(a).sentAt && R(a).startedAt && R(a).endedAt
  && R(a).sentAt <= R(a).startedAt && R(a).startedAt <= R(a).endedAt);
check('A actuator name joined', R(a).actuatorName === 'Output 1' && R(a).nodeId === 'NODE-TA0001');

check('B held run ended by Stop: stopped, complete', R(b1).result === 'stopped' && R(b1).complete === true, JSON.stringify(R(b1)));
check('B on-time = start→stop on node clock (45000)', R(b1).ranMs === 45000 && R(b1).ranSource === 'node clock', `${R(b1).ranMs}`);
check('B level 50 % at 100 Hz → corrected duty 120 sent, level and freq kept', R(b1).duty === 120 && R(b1).levelPct === 50 && R(b1).freq === 100 && R(b1).mode === 'pwm');
check('B ended by the stop command', R(b1).endedByCid === b2 && R(b1).endedAt != null);
check('B issued on the edge by Bob', R(b1).issuedBy === 'Bob Designer' && R(b1).issuedVia === 'edge');
check('B stop row: kind stop, done', R(b2).kind === 'stop' && R(b2).result === 'done' && R(b2).complete === true && R(b2).ranMs == null);

check('C timed run cut by Stop: stopped early, incomplete', R(c1).result === 'stopped early' && R(c1).complete === false, JSON.stringify(R(c1)));
check('C ran 3000 of 30000 ms', R(c1).ranMs === 3000 && R(c1).requestedMs === 30000);

check('D first run replaced early, incomplete', R(d1).result === 'replaced early' && R(d1).complete === false, JSON.stringify(R(d1)));
check('D first ran 2000 ms (until the new start)', R(d1).ranMs === 2000);
check('D second run completed 5001 ms', R(d2).result === 'completed' && R(d2).ranMs === 5001);

check('E held run replaced: replaced, complete', R(e1).result === 'replaced' && R(e1).complete === true && R(e1).ranMs === 60000, JSON.stringify(R(e1)));
check('E replacement stopped after 30000 ms', R(e2).result === 'stopped' && R(e2).ranMs === 30000);

check('F failed: incomplete, message kept', R(f1).result === 'failed' && R(f1).complete === false && R(f1).ackMessage === 'output driver fault');
check('F expired recognised', R(f2).result === 'expired' && R(f2).complete === false && R(f2).ranMs == null);

check('J unsynced node clock ignored → ack arrival time', R(j).ranSource === 'ack arrival' && R(j).ranMs >= 1150 && R(j).ranMs < 5000, `${R(j).ranMs} ${R(j).ranSource}`);
const jdb = (await adminPool.query('SELECT node_started_ms, node_ended_ms FROM commands WHERE cid = $1', [j])).rows[0];
check('J boot-time act_ms not stored', jdb.node_started_ms == null && jdb.node_ended_ms == null);

check('I out of order: stays completed', R(i).result === 'completed' && R(i).ackStatus === 'completed', JSON.stringify(R(i)));
check('I late started does not reflect on the actuator', late.ok && late.actuator === null, JSON.stringify(late));
const idb = (await adminPool.query('SELECT node_started_ms, node_ended_ms FROM commands WHERE cid = $1', [i])).rows[0];
check('I duplicates keep first times (end 2003, start 1)', Number(idb.node_ended_ms) === T + 2003 && Number(idb.node_started_ms) === T + 1);
check('I on-time 2002 ms', R(i).ranMs === 2002, `${R(i).ranMs}`);
const out8 = A1.actuators.find((x) => x.port === 'OUT8');
check('I actuator shows completed + off', out8?.lastAck === 'completed' && out8?.state === 0, JSON.stringify(out8));

check('G delivered but silent > 5 min: no response', R(g1).result === 'no response' && R(g1).complete === false, JSON.stringify(R(g1)));
check('G never delivered: not delivered', R(g2).result === 'not delivered' && R(g2).complete === false);
check('G just sent: pending, unknown', R(g3).result === 'pending' && R(g3).complete === null);
check('G cross-tenant ack refused / no effect', R(g3).ackStatus === 'pending' && cross.matchedCommand === false, `cross=${JSON.stringify(cross)}`);

check('H timed within window: running, so far', R(h1).result === 'running' && R(h1).complete === null && R(h1).ranMs >= 0, JSON.stringify(R(h1)));
check('H timed past window: no completion report', R(h2).result === 'no completion report' && R(h2).complete === null, JSON.stringify(R(h2)));

check('K unknown ack status rejected', kr.ok === false && /unknown ack status/.test(kr.error), JSON.stringify(kr));
check('K command untouched', R(k).ackStatus === 'pending');

check('held run: running, on-time so far ≈ 1.5 s', R(r1).result === 'running' && R(r1).ranSource === 'node clock' || (R(r1).result === 'running' && R(r1).ranSource === 'so far' && R(r1).ranMs >= 1400), JSON.stringify(R(r1)));
check('lost started ack: completed, on-time unknown', R(l).result === 'completed' && R(l).ranMs == null);

// ── Isolation and filters ───────────────────────────────────────────────────
check('org A sees only its own rows', H.every((x) => x.nodeId.startsWith('NODE-TA')) && !row(H, bcid));
const HB = await hist(tB);
check('org B sees only its own row', HB.length === 1 && HB[0].cid === bcid && HB[0].result === 'completed');
const bAsksA = await hist(tB, { device: 'acta-test:NODE-TA0001' });
check("org B asking for org A's node gets nothing (not everything)", bAsksA.length === 0);
// No tenant set: the RLS policy yields zero rows on a fresh connection, or an
// error on a pooled one whose setting was cleared to ''. Both refuse.
const noTenant = await pool.connect();
try {
  let n = null, err = null;
  try { n = (await noTenant.query('SELECT count(*)::int AS n FROM actuation_history()')).rows[0].n; }
  catch (e) { err = e; }
  check('no tenant set: refused (zero rows or error)', n === 0 || err?.code === '22P02', `n=${n} err=${err?.message}`);
} finally { noTenant.release(); }
const port3 = await hist(tA, { device: 'acta-test:NODE-TA0001', port: 'OUT3' });
check('filter by device + port', port3.length === 2 && port3.every((x) => x.output === 'OUT3'));
const lim = await hist(tA, { limit: 3 });
check('limit honoured, newest first', lim.length === 3 && lim[0].sentAt >= lim[1].sentAt && lim[1].sentAt >= lim[2].sentAt);
const future = await hist(tA, { since: new Date(Date.now() + 3600e3).toISOString() });
check('since in the future: empty', future.length === 0);
const since = await hist(tA, { device: 'acta-test:NODE-TA0001', port: 2, since: new Date(Date.now() - 3600e3).toISOString() });
check('since window keeps "ended by" across rows', row(since, b1)?.result === 'stopped');
for (const [q, label] of [[{ port: 9 }, 'port 9'], [{ port: 'x' }, 'port x'], [{ since: 'yesterday' }, 'bad since'], [{ limit: -1 }, 'limit -1']]) {
  let err = null;
  try { await hist(tA, q); } catch (e) { err = e; }
  check(`rejects ${label} with 400`, err?.status === 400, err?.message);
}
const big = await hist(tA, { limit: 999999 });
check('limit capped (5000)', big.length <= 5000);

// K: an ack saved from a STALE cache (the Lambda loads its cache once per run)
// must not erase a command that another process (Vercel) wrote after that.
{
  const act = A1.actuators[0];
  await withTenant(tA, (c) => c.query(
    `UPDATE actuators SET mode='pwm', duty=120, freq=100, level_pct=50 WHERE device_id=$1 AND actuator_code=$2`,
    [A1._uuid, act.id]));
  Object.assign(act, { mode: 'bin', duty: 0, freq: 1000, levelPct: null });   // the stale cache
  setActuatorAck(A1, act.id, { status: 'started', state: 1 });
  await drainWrites?.(); await new Promise((r) => setTimeout(r, 300));
  const { rows: [k] } = await withTenant(tA, (c) => c.query(
    `SELECT mode, duty, freq, level_pct::float AS lp, last_ack, state FROM actuators WHERE device_id=$1 AND actuator_code=$2`,
    [A1._uuid, act.id]));
  check('K stale-cache ack keeps the command (pwm, duty 120, 100 Hz, level 50)',
    k.mode === 'pwm' && k.duty === 120 && k.freq === 100 && k.lp === 50 && k.last_ack === 'started' && k.state === 1, JSON.stringify(k));
}

// L: the target level survives the actuator row losing it (the tier sync
// copying up a row without it) on both tiers, and a refused command after it
// doesn't replace it. Cloud: api/_read.js; edge: the cache via refreshConfig.
{
  const act = A1.actuators[0];
  const port = Number(String(act.port).slice(3));
  const env = (cid) => ({ t: 'cmd', v: 1, cid, action: 'actuate', port, mode: 'pwm', duty: 120, freq: 100, dur: 0 });
  await recordCommand(A1, env(`l-ok-${Date.now()}`), {}, 50);
  await new Promise((r) => setTimeout(r, 20));
  await recordCommand(A1, env(`l-bad-${Date.now()}`), {}, 80);
  await adminPool.query(`UPDATE commands SET status='failed' WHERE cid LIKE 'l-bad-%'`);
  await adminPool.query(`UPDATE actuators SET level_pct=NULL WHERE device_id=$1 AND actuator_code=$2`, [A1._uuid, act.id]);
  act.levelPct = null;
  await refreshConfig();
  const path = await import('node:path'), { pathToFileURL } = await import('node:url');
  const web = path.resolve(process.env.WEB_REPO ?? '../SENSEable');
  const { readDevices } = await import(pathToFileURL(path.join(web, 'api', '_read.js')).href);
  const cloud = (await readDevices(adminPool, { tenantSlug: 'acta-test' }))
    .find((d) => d.nodeId === A1.nodeId)?.actuators.find((x) => x.id === act.id);
  check('L target level from the latest accepted command: edge 50, cloud 50',
    act.levelPct === 50 && cloud?.levelPct === 50, `edge ${act.levelPct} cloud ${cloud?.levelPct}`);
}

// ── Volume ──────────────────────────────────────────────────────────────────
await adminPool.query(`
  INSERT INTO commands (tenant_id, device_id, cid, action, mode, port, payload, status, created_at, issued_via)
  SELECT $1, $2, 'bulk-' || g, 'actuate', 'bin', 1 + (g % 8),
         jsonb_build_object('mode','bin','state', g % 2,'dur', 1000, 'port', 1 + (g % 8)),
         'completed', now() - (g || ' seconds')::interval, 'system'
    FROM generate_series(1, 20000) g`, [tA, A2._uuid]);
const t0 = Date.now();
const bulk = await hist(tA, { limit: 500 });
const tq = Date.now() - t0;
check(`20 000 extra commands: 500 newest in ${tq} ms (< 1500)`, bulk.length === 500 && tq < 1500);

// DUMP_JSON=<file>: keep the scenario rows (before the bulk insert) for a UI check.
if (process.env.DUMP_JSON) {
  const { writeFileSync } = await import('node:fs');
  writeFileSync(process.env.DUMP_JSON, JSON.stringify({ count: H.length, actuations: H }, null, 2));
}
await adminPool.query('DELETE FROM tenants WHERE slug IN ($1, $2)', ['acta-test', 'actb-test']);
console.log(`\n${pass} passed, ${fail} failed`);
await pool.end(); await adminPool.end();
process.exit(fail ? 1 : 0);
