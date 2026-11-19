// auth-probe.js ──────────────────────────────────────────────────────────────
// Diagnostic for "the dashboard boots me back to the login screen". Signs in
// like the browser does and, every --every-s seconds, makes the same calls the
// dashboard's sign-in state depends on, logging status, time and any error:
//
//   tenant_for_auth  Supabase RPC: "which organization is this user in?". The
//                    dashboard shows the LOGIN SCREEN whenever this fails or
//                    comes back empty (AuthContext.jsx), so a failure here at the
//                    moment you get booted is the cause.
//   auth/user        Supabase Auth: is the session still valid?
//   orgs/me          Vercel: Team page (members, Tenant ID, org code)
//   devices          Vercel: Overview data
//   health           Vercel + database liveness, no login
//   token refresh    done like supabase-js, ~60 s before the token expires
//
// Run it while you reproduce the problem in the browser. Press Enter in this
// terminal the moment you get booted: a MARK line is written, so the calls
// around it are easy to find. Ctrl-C prints a summary.
//
//   cd ~/Code/Thesis/senseable-api
//   node scripts/auth-probe.js                    (every 2 s, account from .env.latency)
//   node scripts/auth-probe.js --every-s 1
//
// Login: LATENCY_SUPABASE_URL, LATENCY_SUPABASE_ANON, LATENCY_API_BASE,
// LATENCY_EMAIL, LATENCY_PASSWORD from .env.latency (use the account that gets
// booted). Writes runs/auth-probe/probe-<start>.csv. Reads only; changes nothing.

import dotenv from 'dotenv';
import fs from 'node:fs';
import path from 'node:path';

dotenv.config({ path: process.env.LATENCY_ENV ?? '.env.latency', override: true, quiet: true });
const E = process.env;
const argv = process.argv.slice(2);
const arg = (n, d) => { const i = argv.indexOf(`--${n}`); return i >= 0 ? argv[i + 1] : d; };
const EVERY_MS = Number(arg('every-s', '2')) * 1000;
const SUPA = E.LATENCY_SUPABASE_URL?.replace(/\/$/, '');
const API = E.LATENCY_API_BASE?.replace(/\/$/, '');
const ANON = E.LATENCY_SUPABASE_ANON;
if (!SUPA || !API || !ANON || !E.LATENCY_EMAIL || !E.LATENCY_PASSWORD || !(EVERY_MS >= 500)) {
  console.error('Needs LATENCY_SUPABASE_URL, LATENCY_SUPABASE_ANON, LATENCY_API_BASE, LATENCY_EMAIL, ' +
                'LATENCY_PASSWORD in .env.latency (run from senseable-api); --every-s ≥ 0.5');
  process.exit(2);
}

const started = new Date();
const outDir = path.resolve(arg('out', './runs/auth-probe'));
fs.mkdirSync(outDir, { recursive: true });
const file = path.join(outDir, `probe-${started.toISOString().replace(/[:.]/g, '-')}.csv`);
fs.writeFileSync(file, 'time,probe,status,ms,verdict,detail\n');
const csv = (v) => `"${String(v ?? '').replace(/"/g, '""')}"`;
const log = (probe, status, ms, verdict, detail = '') =>
  fs.appendFileSync(file, [new Date().toISOString(), probe, status, ms, verdict, detail].map(csv).join(',') + '\n');

const stats = new Map();   // probe → { n, fail, ms: [] }
const tally = (probe, ok, ms) => {
  const s = stats.get(probe) ?? { n: 0, fail: 0, ms: [] };
  s.n++; if (!ok) s.fail++; s.ms.push(ms); stats.set(probe, s);
};

// One timed request; never throws. 15 s timeout, like a browser giving up.
async function call(method, url, { token, body, apikey = true } = {}) {
  const headers = { 'content-type': 'application/json' };
  if (apikey) headers.apikey = ANON;
  if (token) headers.authorization = `Bearer ${token}`;
  const t = Date.now();
  try {
    const r = await fetch(url, { method, headers, body: body ? JSON.stringify(body) : undefined,
                                 signal: AbortSignal.timeout(15_000) });
    const text = await r.text();
    let json = null; try { json = JSON.parse(text); } catch { /* not json */ }
    return { status: r.status, ms: Date.now() - t, json, text: text.slice(0, 300) };
  } catch (e) {
    return { status: 0, ms: Date.now() - t, json: null,
             text: e.name === 'TimeoutError' ? 'TIMEOUT (15 s)' : `NETWORK: ${e.cause?.code ?? e.message}` };
  }
}

let session = null;   // { access_token, refresh_token, expires_at, user }
async function signIn() {
  const r = await call('POST', `${SUPA}/auth/v1/token?grant_type=password`,
    { body: { email: E.LATENCY_EMAIL, password: E.LATENCY_PASSWORD } });
  const ok = r.status === 200 && r.json?.access_token;
  log('sign in', r.status, r.ms, ok ? 'ok' : 'FAIL', ok ? E.LATENCY_EMAIL : r.text);
  if (!ok) throw new Error(`sign-in failed (${r.status}): ${r.text}`);
  session = r.json;
}
async function refreshIfDue() {
  if (Date.now() / 1000 < session.expires_at - 60) return null;
  const r = await call('POST', `${SUPA}/auth/v1/token?grant_type=refresh_token`,
    { body: { refresh_token: session.refresh_token } });
  const ok = r.status === 200 && r.json?.access_token;
  log('token refresh', r.status, r.ms, ok ? 'ok' : 'FAIL', ok ? '' : r.text);
  tally('token refresh', ok, r.ms);
  if (ok) session = r.json;
  // A failed refresh is a REAL sign-out in the browser (supabase-js drops the session).
  return `token refresh ${ok ? 'ok' : `FAIL ${r.status} ${r.text}`} ${r.ms}ms`;
}

// Each probe returns [status, ms, ok, verdict-detail]. `boot` marks the one
// whose failure sends the dashboard to the login screen.
const probes = [
  { name: 'tenant_for_auth', boot: true, run: async () => {
    const r = await call('POST', `${SUPA}/rest/v1/rpc/tenant_for_auth`,
      { token: session.access_token, body: { p_auth_id: session.user.id } });
    const rows = Array.isArray(r.json) ? r.json.length : null;
    const ok = r.status === 200 && rows > 0;
    return [r.status, r.ms, ok, ok ? `${r.json[0].slug} (${r.json[0].role_id})`
      : r.status === 200 ? 'EMPTY: no membership row → login screen' : r.text];
  } },
  { name: 'auth/user', run: async () => {
    const r = await call('GET', `${SUPA}/auth/v1/user`, { token: session.access_token });
    return [r.status, r.ms, r.status === 200, r.status === 200 ? '' : r.text];
  } },
  { name: 'orgs/me', run: async () => {
    const r = await call('POST', `${API}/api/orgs/me`, { token: session.access_token, apikey: false, body: {} });
    const ok = r.status === 200 && r.json?.ok;
    return [r.status, r.ms, ok, ok ? `${r.json.members?.length ?? 0} member(s)` : r.text];
  } },
  { name: 'devices', run: async () => {
    const r = await call('GET', `${API}/api/devices`, { token: session.access_token, apikey: false });
    const ok = r.status === 200 && Array.isArray(r.json);
    return [r.status, r.ms, ok, ok ? `${r.json.length} node(s)` : r.text];
  } },
  { name: 'health', run: async () => {
    const r = await call('GET', `${API}/api/health`, { apikey: false });
    return [r.status, r.ms, r.status === 200 && r.json?.ok, r.status === 200 ? '' : r.text];
  } },
];

let running = true;
process.stdin.on('data', () => {
  log('MARK', '', '', 'MARK', 'booted to login (Enter pressed)');
  console.log(`\n=========== MARK ${new Date().toLocaleTimeString()}  (you pressed Enter) ===========\n`);
});

function summary() {
  const q = (a, p) => { const s = [...a].sort((x, y) => x - y); return s.length ? s[Math.min(s.length - 1, Math.floor(p * s.length))] : '—'; };
  console.log(`\nSummary since ${started.toLocaleTimeString()}   (file: ${file})`);
  for (const [name, s] of stats) {
    console.log(`  ${name.padEnd(16)} ${String(s.n).padStart(5)} calls  ${String(s.fail).padStart(4)} failed` +
                `   median ${q(s.ms, 0.5)} ms   p95 ${q(s.ms, 0.95)} ms   max ${Math.max(...s.ms)} ms`);
  }
}
process.on('SIGINT', () => { running = false; summary(); process.exit(0); });

await signIn();
console.log(`Probing every ${EVERY_MS / 1000} s as ${E.LATENCY_EMAIL}. Reproduce in the browser; press Enter here when you get booted; Ctrl-C to stop.`);
console.log(`Writing ${file}\n`);
while (running) {
  const t = Date.now();
  const refreshed = await refreshIfDue();
  if (refreshed) console.log(`${new Date().toLocaleTimeString()}  ${refreshed}`);
  const results = await Promise.all(probes.map(async (p) => {
    const [status, ms, ok, detail] = await p.run();
    log(p.name, status, ms, ok ? 'ok' : 'FAIL', detail);
    tally(p.name, ok, ms);
    return { p, status, ms, ok, detail };
  }));
  const bad = results.filter((r) => !r.ok);
  const line = results.map((r) => `${r.p.name} ${r.ok ? r.status : `✗${r.status}`} ${r.ms}ms`).join('  │  ');
  const boot = bad.some((r) => r.p.boot);
  console.log(`${new Date().toLocaleTimeString()}  ${line}${boot ? '   <<< WOULD BOOT TO LOGIN' : ''}`);
  for (const r of bad) console.log(`           ${r.p.name}: ${r.detail}`);
  await new Promise((res) => setTimeout(res, Math.max(0, EVERY_MS - (Date.now() - t))));
}
