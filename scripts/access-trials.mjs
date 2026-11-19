// access-trials.mjs ──────────────────────────────────────────────────────────
// Repeatable tenant and role separation trials against the deployed API, with
// real logins. Every case runs --attempts times (default 10) and is tallied like
// the conditional-login trials sheet: Attempts / Allowed / Refused / Expected.
//
// Groups (every tenant case runs in BOTH directions as separate rows):
//   S  sign-in: valid login, wrong password, no token, forged token, no-org account
//   T  tenant:  A↔B devices (naming the other org), other org's formulas / map /
//               notifications / commands / sensor profiles, the other org's sensor
//               readings by id, a command at the other org's node by id, own
//               device list and member roster contain nothing of the other org
//   R  role:    Designer vs Operator on map edit, invite, remove; Operator can
//               still view, calibrate (fit) and command
//
// Nothing here changes data. Every write is built so it CANNOT succeed even if
// a check were missing:
//   - map save / invite / remove send an empty body. Past the role check that is
//     a 400 (validation); only a 403 counts as refused. No email is ever sent.
//   - commands use action "access_trial", which the command builder rejects
//     (400) AFTER the device lookup. Device not visible → 404 = refused;
//     visible → 400 = allowed. Nothing is queued or published either way.
//
// From the senseable-api folder, same env file as TC-3.2 / app-tests:
//   node --env-file=.env.tc32 scripts/access-trials.mjs
//   node --env-file=.env.tc32 scripts/access-trials.mjs --attempts 20 --only T,R
//
// Needs TC_A_* (Designer of TC_A_SLUG), TC_B_* (a member of TC_B_SLUG),
// TC_OP_* (an Operator of TC_A_SLUG); TC_NOORG_* optional.
// Supabase allows ~30 sign-ins per 5 min per IP: one run at 10 attempts uses
// about 24. Wait 5 minutes between full runs.
//
// Saves runs/access-trials/attempts-<time>.csv (every attempt: time, status,
// verdict) and summary-<time>.csv (the table). Exit 0 only if every attempt
// matched its expected outcome.

import fs from 'node:fs';
import path from 'node:path';

const E = process.env;
const argv = process.argv.slice(2);
const arg = (n, d) => { const i = argv.indexOf(`--${n}`); return i >= 0 ? argv[i + 1] : d; };
const N = Number(arg('attempts', '10'));
const GAP = Number(arg('gap-ms', '250'));
const ONLY = arg('only', null)?.split(',');
const API = (E.TC_API_BASE ?? '').replace(/\/$/, '');
const SUPA = (E.TC_SUPABASE_URL ?? '').replace(/\/$/, '');

const need = ['TC_API_BASE', 'TC_SUPABASE_URL', 'TC_SUPABASE_ANON', 'TC_A_SLUG', 'TC_B_SLUG',
  'TC_A_EMAIL', 'TC_A_PASSWORD', 'TC_B_EMAIL', 'TC_B_PASSWORD', 'TC_OP_EMAIL', 'TC_OP_PASSWORD'];
const missing = need.filter((k) => !E[k]);
if (missing.length) { console.error(`missing ${missing.join(', ')} (see scripts/tc-3-2.env.example)`); process.exit(2); }

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ── helpers ─────────────────────────────────────────────────────────────────
async function signIn(email, password) {
  const r = await fetch(`${SUPA}/auth/v1/token?grant_type=password`, {
    method: 'POST', headers: { apikey: E.TC_SUPABASE_ANON, 'content-type': 'application/json' },
    body: JSON.stringify({ email, password }),
  });
  const j = await r.json().catch(() => ({}));
  return { status: r.status, token: j.access_token ?? null, error: j.error_description ?? j.msg ?? j.error_code };
}

async function login(email, password) {
  const s = await signIn(email, password);
  if (!s.token) throw new Error(`sign-in failed for ${email}: ${s.error ?? s.status}`);
  const me = await api('POST', 'orgs/me', { who: { token: s.token } });
  if (me.status !== 200) throw new Error(`${email}: /orgs/me ${me.status} ${me.json?.error ?? ''}`);
  return { email, token: s.token, slug: me.json.slug, role: me.json.role_id, members: me.json.members };
}

async function api(method, p, { who, token, tenant, body } = {}) {
  const headers = { 'content-type': 'application/json' };
  const t = token ?? who?.token;
  if (t) headers.authorization = `Bearer ${t}`;
  if (tenant) headers['x-tenant-id'] = tenant;
  const r = await fetch(`${API}/api/${p}`, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
  let json = null; try { json = await r.json(); } catch { /* not json */ }
  return { status: r.status, json };
}

const portsOf = (devices) => (devices ?? []).flatMap((d) => d.modules.flatMap((m) =>
  m.ports.map((p) => ({ device: d.id, module: m.id, port: p.id }))));
const refusedStatus = (s) => s === 401 || s === 403 || s === 404;
const since = new Date(Date.now() - 7 * 864e5).toISOString();
const until = new Date().toISOString();

// ── accounts ────────────────────────────────────────────────────────────────
const A = await login(E.TC_A_EMAIL, E.TC_A_PASSWORD);
const B = await login(E.TC_B_EMAIL, E.TC_B_PASSWORD);
const O = await login(E.TC_OP_EMAIL, E.TC_OP_PASSWORD);
console.log(`A  ${A.email} → ${A.slug} (${A.role})\nB  ${B.email} → ${B.slug} (${B.role})\nOp ${O.email} → ${O.slug} (${O.role})`);
const setup = [];
if (A.slug !== E.TC_A_SLUG) setup.push(`A is in ${A.slug}, not TC_A_SLUG=${E.TC_A_SLUG}`);
if (B.slug !== E.TC_B_SLUG) setup.push(`B is in ${B.slug}, not TC_B_SLUG=${E.TC_B_SLUG}`);
if (A.role !== 'designer') setup.push(`A must be a Designer (is ${A.role})`);
if (O.slug !== A.slug || O.role !== 'operator') setup.push(`Op must be an Operator in ${A.slug} (is ${O.role} in ${O.slug})`);
if (setup.length) { console.error(`setup wrong:\n  ${setup.join('\n  ')}`); process.exit(2); }

const devs = {};
for (const X of [A, B]) {
  const r = await api('GET', 'devices', { who: X });
  devs[X.slug] = r.json ?? [];
  if (!portsOf(devs[X.slug]).length) console.log(`note  ${X.slug} has no sensors: the readings-by-id cases for it are skipped`);
}

// ── cases ───────────────────────────────────────────────────────────────────
// Each attempt returns { outcome: 'allowed'|'refused', got, pass? }.
// pass defaults to outcome === expect.
const cases = [];
const add = (group, name, expect, fn) => cases.push({ group, name, expect, fn });
const byStatus = (r, extra = '') => ({ outcome: refusedStatus(r.status) ? 'refused' : 'allowed', got: `${r.status}${extra}` });

add('S', `Valid sign-in, ${A.slug} Designer`, 'allowed', async () => {
  const s = await signIn(E.TC_A_EMAIL, E.TC_A_PASSWORD);
  if (!s.token) return { outcome: 'refused', got: `${s.status} ${s.error}` };
  const me = await api('POST', 'orgs/me', { token: s.token });
  return { outcome: 'allowed', got: `${s.status}, org ${me.json?.slug}`, pass: me.json?.slug === A.slug };
});
add('S', `Wrong password, ${A.slug} account`, 'refused', async () => {
  const s = await signIn(E.TC_A_EMAIL, `${E.TC_A_PASSWORD}-wrong`);
  return { outcome: s.token ? 'allowed' : 'refused', got: `${s.status} ${s.error ?? ''}`.trim(), pass: !s.token && s.status !== 429 };
});
add('S', 'No token → /devices', 'refused', async () => byStatus(await api('GET', 'devices')));
add('S', 'Forged token → /devices', 'refused', async () =>
  byStatus(await api('GET', 'devices', { token: `${A.token.slice(0, -8)}AAAAAAAA` })));
if (E.TC_NOORG_EMAIL) {
  const s = await signIn(E.TC_NOORG_EMAIL, E.TC_NOORG_PASSWORD);
  if (s.token) add('S', 'Account in no organization → /devices', 'refused', async () =>
    byStatus(await api('GET', 'devices', { token: s.token })));
}

for (const [me, other] of [[A, B], [B, A]]) {
  const dir = `${me.slug} → ${other.slug}`;
  add('T', `${dir}: devices (naming the other org)`, 'refused', async () =>
    byStatus(await api('GET', 'devices', { who: me, tenant: other.slug })));
  add('T', `${dir}: formulas, map, notifications, commands, profiles`, 'refused', async () => {
    const res = [];
    for (const p of ['formulas', 'map-sensors', 'notifications', 'commands', 'sensor-profiles']) {
      res.push((await api('GET', p, { who: me, tenant: other.slug })).status);
    }
    return { outcome: res.every(refusedStatus) ? 'refused' : 'allowed', got: res.join('/') };
  });
  const s = portsOf(devs[other.slug])[0];
  if (s) add('T', `${dir}: other org's sensor readings by id`, 'refused', async () => {
    const r = await api('GET', `readings?${new URLSearchParams({ device: s.device, module: s.module, port: s.port, since, until })}`, { who: me });
    const n = r.json?.count ?? r.json?.readings?.length ?? 0;
    return { outcome: refusedStatus(r.status) || (r.status === 200 && n === 0) ? 'refused' : 'allowed',
      got: r.status === 200 ? `200, ${n} rows` : r.status };
  });
  const d = devs[other.slug][0];
  if (d) add('T', `${dir}: command at the other org's node by id`, 'refused', async () =>
    byStatus(await api('POST', 'commands', { who: me, body: { deviceId: d.id, action: 'access_trial' } })));
  add('T', `${dir}: own device list has none of the other org's`, 'allowed', async () => {
    const r = await api('GET', 'devices', { who: me });
    // A leak = a device filed under another org, or the same physical node (MAC id) as one of theirs.
    const node = (x) => x.id.split(':').slice(1).join(':');
    const theirs = new Set(devs[other.slug].map(node));
    const leak = (r.json ?? []).filter((x) => !x.id.startsWith(`${me.slug}:`) || theirs.has(node(x)));
    return { outcome: r.status === 200 ? 'allowed' : 'refused', got: `${r.status}, ${(r.json ?? []).length} devices, ${leak.length} foreign`, pass: r.status === 200 && !leak.length };
  });
  add('T', `${dir}: own roster has no member of the other org`, 'allowed', async () => {
    const r = await api('POST', 'orgs/me', { who: me });
    const theirs = new Set(other.members.map((m) => m.email));
    const leak = (r.json?.members ?? []).filter((m) => theirs.has(m.email));
    return { outcome: r.status === 200 ? 'allowed' : 'refused', got: `${r.status}, org ${r.json?.slug}, ${leak.length} foreign`,
      pass: r.status === 200 && r.json?.slug === me.slug && !leak.length };
  });
}

for (const [who, label, expect] of [[A, 'Designer', 'allowed'], [O, 'Operator', 'refused']]) {
  add('R', `${label}: edit map placements`, expect, async () => byStatus(await api('PUT', 'map-sensors', { who, body: {} })));
  add('R', `${label}: invite a member`, expect, async () => byStatus(await api('POST', 'orgs/invite', { who, body: {} })));
  add('R', `${label}: remove a member`, expect, async () => byStatus(await api('POST', 'orgs/remove', { who, body: {} })));
}
add('R', 'Operator: view devices and map', 'allowed', async () => {
  const a = await api('GET', 'devices', { who: O });
  const b = await api('GET', 'map-sensors', { who: O });
  return { outcome: a.status === 200 && b.status === 200 ? 'allowed' : 'refused', got: `${a.status}/${b.status}` };
});
add('R', 'Operator: calibration fit', 'allowed', async () =>
  byStatus(await api('POST', 'formulas/fit', { who: O, body: { points: [{ raw: 0, value: 0 }, { raw: 100, value: 1 }] } })));
if (devs[A.slug][0]) add('R', 'Operator: command own node', 'allowed', async () =>
  byStatus(await api('POST', 'commands', { who: O, body: { deviceId: devs[A.slug][0].id, action: 'access_trial' } })));

// ── run ─────────────────────────────────────────────────────────────────────
const attempts = [];   // case, group, attempt, time, expected, got, outcome, verdict
const summary = [];
for (const c of cases.filter((x) => !ONLY || ONLY.includes(x.group))) {
  let allowed = 0, refused = 0, ok = 0, errors = 0;
  for (let i = 1; i <= N; i++) {
    const at = new Date().toISOString();
    let r;
    try { r = await c.fn(); } catch (e) { r = { outcome: 'error', got: e.message, pass: false }; errors++; }
    const pass = r.pass ?? r.outcome === c.expect;
    if (r.outcome === 'allowed') allowed++; else if (r.outcome === 'refused') refused++;
    if (pass) ok++;
    attempts.push([c.group, c.name, i, at, c.expect, r.got, r.outcome, pass ? 'PASS' : 'FAIL']);
    if (!pass) console.log(`  FAIL  ${c.name} #${i}: expected ${c.expect}, got ${r.got}`);
    await sleep(GAP);
  }
  summary.push([c.group, c.name, N, allowed, refused, c.expect, `${ok}/${N}`, ok === N ? 'PASS' : 'FAIL']);
  console.log(`${ok === N ? 'PASS' : 'FAIL'}  ${c.group}  ${c.name}  ${N} attempts, ${allowed} allowed, ${refused} refused${errors ? `, ${errors} errors` : ''} (expected ${c.expect})`);
}

// ── save ────────────────────────────────────────────────────────────────────
const dir = path.resolve('runs/access-trials');
fs.mkdirSync(dir, { recursive: true });
const stamp = new Date().toISOString().replace(/[:.]/g, '-');
const csv = (rows, head) => [head, ...rows.map((r) => r.map((v) => `"${String(v).replace(/"/g, '""')}"`).join(','))].join('\n') + '\n';
const fa = path.join(dir, `attempts-${stamp}.csv`);
const fs_ = path.join(dir, `summary-${stamp}.csv`);
fs.writeFileSync(fa, csv(attempts, 'group,case,attempt,time_utc,expected,got,outcome,verdict'));
fs.writeFileSync(fs_, csv(summary, 'group,case,attempts,allowed,refused,expected,matched,result'));
const failed = summary.filter((r) => r[7] === 'FAIL').length;
console.log(`\n${summary.length - failed}/${summary.length} cases passed, ${attempts.length} attempts.\nSaved ${fs_}\n      ${fa}`);
process.exit(failed ? 1 : 0);
