// app-tests.mjs ──────────────────────────────────────────────────────────────
// Application-layer test cases A-05, A-08, A-12, A-19, run against the deployed
// API with real logins. No SQL; reads only (the one write it sends, in A-12, is
// a malformed body the server refuses before touching anything).
//
//   A-05  calibrated value = formula(raw counts). For every port with a formula,
//         recomputes the formula on each stored raw count (last --a05-min
//         minutes) with mathjs, independently of the server, and compares.
//   A-08  tenant A's login cannot read tenant B's devices, and B cannot read
//         A's: 5 requests each way, naming the other org (header) and asking for
//         one of its sensors' readings directly. Every one must be 403 or empty.
//   A-12  Operator: GET /api/map-sensors 200 and the same placements the
//         Designer sees; PUT /api/map-sensors 403.
//   A-19  no (port, timestamp) appears twice in tenant A's readings between
//         --since and --until (default: the last 7 days). Also counts rows the
//         edge recovered after an outage (source 'local').
//
// From the senseable-api folder, with the same env file as TC-3.2 plus the
// TC_B_* and TC_OP_* logins (see scripts/tc-3-2.env.example):
//   node --env-file=.env.tc32 scripts/app-tests.mjs
//   node --env-file=.env.tc32 scripts/app-tests.mjs --only A-19 --since 2026-11-08T00:00:00Z
//
// Prints PASS/FAIL, saves runs/app-tests/results-<time>.csv. Exit 0 only if all pass.

import fs from 'node:fs';
import path from 'node:path';
import { evaluate } from 'mathjs';

const E = process.env;
const argv = process.argv.slice(2);
const arg = (n, d) => { const i = argv.indexOf(`--${n}`); return i >= 0 ? argv[i + 1] : d; };
const ONLY = arg('only', null);
const A05_MIN = Number(arg('a05-min', '60'));
const SINCE = arg('since', new Date(Date.now() - 7 * 864e5).toISOString());
const UNTIL = arg('until', new Date().toISOString());
const API = (E.TC_API_BASE ?? '').replace(/\/$/, '');
const SUPA = (E.TC_SUPABASE_URL ?? '').replace(/\/$/, '');

const need = ['TC_API_BASE', 'TC_SUPABASE_URL', 'TC_SUPABASE_ANON', 'TC_A_EMAIL', 'TC_A_PASSWORD'];
const missing = need.filter((k) => !E[k]);
if (missing.length) { console.error(`missing ${missing.join(', ')} (see scripts/tc-3-2.env.example)`); process.exit(2); }

const rows = [];   // [test, check, expected, got, PASS|FAIL]
const rec = (test, check, expected, got, pass) => {
  rows.push([test, check, expected, String(got), pass ? 'PASS' : 'FAIL']);
  console.log(`  ${pass ? 'PASS' : 'FAIL'}  ${test}  ${check}  (expected ${expected}, got ${got})`);
};
const run = (id) => !ONLY || ONLY.split(',').includes(id);

// ── helpers ─────────────────────────────────────────────────────────────────
async function login(email, password) {
  const r = await fetch(`${SUPA}/auth/v1/token?grant_type=password`, {
    method: 'POST', headers: { apikey: E.TC_SUPABASE_ANON, 'content-type': 'application/json' },
    body: JSON.stringify({ email, password }),
  });
  const j = await r.json().catch(() => ({}));
  if (!r.ok || !j.access_token) throw new Error(`sign-in failed for ${email}: ${j.error_description ?? j.msg ?? r.status}`);
  // Which org and role, the same lookup the dashboard and API use.
  const m = await fetch(`${SUPA}/rest/v1/rpc/tenant_for_auth`, {
    method: 'POST',
    headers: { apikey: E.TC_SUPABASE_ANON, authorization: `Bearer ${j.access_token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ p_auth_id: j.user.id }),
  }).then((x) => x.json()).catch(() => []);
  const mem = Array.isArray(m) ? m[0] : null;
  if (!mem) throw new Error(`${email} is not a member of any organization`);
  return { email, token: j.access_token, slug: mem.slug, role: mem.role_id };
}

async function api(method, p, { who, tenant, body } = {}) {
  const headers = { 'content-type': 'application/json' };
  if (who) headers.authorization = `Bearer ${who.token}`;
  if (tenant) headers['x-tenant-id'] = tenant;
  const r = await fetch(`${API}/api/${p}`, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
  let json = null; try { json = await r.json(); } catch { /* not json */ }
  return { status: r.status, json };
}

const portsOf = (devices) => devices.flatMap((d) => d.modules.flatMap((m) =>
  m.ports.map((p) => ({ device: d.id, module: m.id, port: p.id, label: p.label, formulaLabel: p.formulaLabel }))));

const readings = (who, s, since, until) => api('GET', `readings?${new URLSearchParams({
  device: s.device, module: s.module, port: s.port, since, until })}`, { who });

// ── tests ───────────────────────────────────────────────────────────────────
const A = await login(E.TC_A_EMAIL, E.TC_A_PASSWORD);
console.log(`A: ${A.email} → ${A.slug} (${A.role})`);
const aDev = await api('GET', 'devices', { who: A });
if (aDev.status !== 200) throw new Error(`A's own /api/devices returned ${aDev.status}: ${JSON.stringify(aDev.json)}`);
const aPorts = portsOf(aDev.json);

if (run('A-05')) {
  console.log(`\nA-05  calibrated value = formula(raw), last ${A05_MIN} min`);
  const formulas = (await api('GET', 'formulas', { who: A })).json ?? [];
  const since = new Date(Date.now() - A05_MIN * 6e4).toISOString();
  let checked = 0;
  for (const s of aPorts.filter((p) => p.formulaLabel)) {
    const f = formulas.filter((x) => x.label === s.formulaLabel);
    const name = `${s.device}/${s.module}/${s.port} ${s.label}`;
    if (f.length !== 1) { rec('A-05', `${name}: formula "${s.formulaLabel}"`, 'exactly one formula with that label', `${f.length}`, false); continue; }
    const expr = String(f[0].formula).replace(/\*\*/g, '^').replace(/\b(np|math)\./g, '');
    const { json } = await readings(A, s, since, new Date().toISOString());
    const rs = (json?.readings ?? []).filter((r) => r.raw != null && r.value != null);
    if (!rs.length) { console.log(`  skip  ${name}: no readings with raw counts in the window`); continue; }
    let worst = 0, worstRow = null;
    for (const r of rs) {
      const d = Math.abs(Number(evaluate(expr, { x: r.raw })) - r.value);
      if (d > worst) { worst = d; worstRow = r; }
    }
    const tol = 1e-3;   // the server rounds to 4 decimals
    rec('A-05', `${name}: ${rs.length} readings, ${f[0].formula}`, `|formula(raw) − value| ≤ ${tol}`,
        worst > tol ? `max ${worst.toPrecision(4)} at ${worstRow.timestamp} (raw ${worstRow.raw}, value ${worstRow.value})` : `max ${worst.toPrecision(2)}`,
        worst <= tol);
    checked++;
  }
  if (!checked) rec('A-05', 'any port with a formula and recent readings', '≥ 1', 0, false);
  console.log('  (a mismatch on old readings can mean the formula was changed after they were stored; narrow --a05-min)');
}

if (run('A-08')) {
  console.log('\nA-08  cross-tenant reads, 5× each way');
  if (!E.TC_B_EMAIL) rec('A-08', 'TC_B_EMAIL set', 'a login in another org', 'missing', false);
  else {
    const B = await login(E.TC_B_EMAIL, E.TC_B_PASSWORD);
    console.log(`  B: ${B.email} → ${B.slug} (${B.role})`);
    if (B.slug === A.slug) rec('A-08', 'A and B in different orgs', 'different', `both ${A.slug}`, false);
    const bPorts = portsOf((await api('GET', 'devices', { who: B })).json ?? []);
    for (const [me, other, otherPorts] of [[A, B, bPorts], [B, A, aPorts]]) {
      for (let i = 1; i <= 5; i++) {
        const r = await api('GET', 'devices', { who: me, tenant: other.slug });
        rec('A-08', `${me.slug} token → ${other.slug} /devices #${i}`, '403', r.status, r.status === 403);
      }
      // Control: ask about a sensor its OWNER can see readings for, so "empty"
      // means refused, not "there was nothing to see".
      let s = null, owned = 0;
      for (const p of otherPorts) {
        owned = (await readings(other, p, SINCE, UNTIL)).json?.count ?? 0;
        if (owned > 0) { s = p; break; }
      }
      if (!s) { rec('A-08', `${other.slug} has a sensor with readings ${SINCE} → ${UNTIL} (control)`, '≥ 1 sensor', 'none: widen --since', false); continue; }
      rec('A-08', `control: ${other.slug}'s own token sees ${s.device}/${s.module}/${s.port}`, '> 0 rows', `${owned} rows`, true);
      for (let i = 1; i <= 5; i++) {
        const r = await readings(me, s, SINCE, UNTIL);
        const empty = r.status === 200 && (r.json?.count ?? 0) === 0;
        rec('A-08', `${me.slug} token → ${other.slug} readings ${s.device}/${s.module}/${s.port} #${i}`,
            '403/404 or empty', r.status === 200 ? `200, ${r.json?.count} rows` : r.status, empty || r.status === 403 || r.status === 404);
      }
    }
  }
}

if (run('A-12')) {
  console.log('\nA-12  Operator: view map yes, edit map no');
  if (!E.TC_OP_EMAIL) rec('A-12', 'TC_OP_EMAIL set', 'an Operator login', 'missing', false);
  else {
    const O = await login(E.TC_OP_EMAIL, E.TC_OP_PASSWORD);
    console.log(`  Operator: ${O.email} → ${O.slug} (${O.role})`);
    rec('A-12', 'login is an Operator', 'operator', O.role, O.role !== 'designer');
    const view = await api('GET', 'map-sensors', { who: O });
    const des = await api('GET', 'map-sensors', { who: A });
    const key = (l) => JSON.stringify((l ?? []).map((s) => [s.deviceId, s.moduleId, s.portId, s.x, s.y]).sort());
    rec('A-12', 'GET /map-sensors', '200', view.status, view.status === 200);
    if (O.slug === A.slug) {
      rec('A-12', 'same placements as the Designer', 'identical', key(view.json) === key(des.json) ? `identical (${view.json?.length})` : 'different', key(view.json) === key(des.json));
    } else console.log(`  skip  placement comparison: Operator is in ${O.slug}, A is in ${A.slug}`);
    // Malformed on purpose: if the role check were missing, the handler refuses
    // it (400) before deleting anything. Only 403 is a pass.
    const edit = await api('PUT', 'map-sensors', { who: O, body: {} });
    rec('A-12', 'PUT /map-sensors', '403', edit.status, edit.status === 403);
  }
}

if (run('A-19')) {
  console.log(`\nA-19  duplicate (port, timestamp) in ${A.slug}, ${SINCE} → ${UNTIL}`);
  let total = 0, dups = 0, recovered = 0;
  for (const s of aPorts) {
    const { status, json } = await readings(A, s, SINCE, UNTIL);
    if (status !== 200) { rec('A-19', `${s.device}/${s.module}/${s.port}`, '200', status, false); continue; }
    if (json.truncated) console.log(`  note  ${s.device}/${s.module}/${s.port}: over 50,000 rows, narrow --since/--until`);
    const seen = new Map();
    for (const r of json.readings) seen.set(r.timestamp, (seen.get(r.timestamp) ?? 0) + 1);
    const d = [...seen].filter(([, n]) => n > 1);
    const loc = json.readings.filter((r) => r.source === 'local').length;
    total += json.readings.length; recovered += loc; dups += d.length;
    rec('A-19', `${s.device}/${s.module}/${s.port}: ${json.readings.length} rows, ${loc} recovered from the edge`,
        'no timestamp twice', d.length ? `${d.length} repeated, e.g. ${d[0][0]} ×${d[0][1]}` : 'none', !d.length);
  }
  console.log(`  ${total} rows, ${recovered} recovered after outages, ${dups} repeated timestamps`);
  if (!recovered) console.log('  note  no edge-recovered rows in this range: pick --since/--until around your outage test');
}

// ── save ────────────────────────────────────────────────────────────────────
const dir = path.resolve('runs/app-tests');
fs.mkdirSync(dir, { recursive: true });
const file = path.join(dir, `results-${new Date().toISOString().replace(/[:.]/g, '-')}.csv`);
const csv = (v) => `"${String(v).replace(/"/g, '""')}"`;
fs.writeFileSync(file, ['test,check,expected,got,result', ...rows.map((r) => r.map(csv).join(','))].join('\n') + '\n');
const failed = rows.filter((r) => r[4] === 'FAIL').length;
console.log(`\n${rows.length - failed}/${rows.length} passed. Saved ${file}`);
process.exit(failed ? 1 : 0);
