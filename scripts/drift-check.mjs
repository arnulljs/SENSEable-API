// drift-check.mjs ─ READ-ONLY check that every place SENSEable runs is on the
// same version. Run it before a demo, a defense or a test session:
//
//   node scripts/drift-check.mjs            (from ~/Code/Thesis/senseable-api)
//   node scripts/drift-check.mjs --no-fetch (skip asking GitLab/GitHub for news)
//
// It changes nothing: no writes, no migrations, no restarts. It never prints a
// password or a connection string. Exit code 0 = PASS (warnings allowed),
// 1 = at least one FAIL. A copy of the report goes to runs/drift/ (git-ignored).
//
// What it compares
//   1 git         both repos: uncommitted files, ahead/behind GitLab and GitHub
//   2 migrations  db/migrations files vs what Supabase and the laptop DB applied
//   3 schema      Supabase vs laptop DB: columns, enums, functions, policies, indexes
//   4 settings    behaviour flags in .env / .env.cloud (values only for flags)
//   5 builds      dashboard build vs its source, on-site copy vs the build,
//                 Lambda zip vs its source (and its SHA-256 for the AWS console)
//   6 live        edge service, health endpoints, sync worker, routes on both tiers,
//                 and the dashboard Vercel and the laptop actually SERVE vs the build
//   7 mirrors     code that must be identical on both tiers (config SQL, command
//                 builder behaviour) and no mock/demo data in the dashboard
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import dotenv from 'dotenv';
import pg from 'pg';

// The senseable-api repo root, derived from this script's own location
// (scripts/drift-check.mjs → repo root) so the check works from any cwd.
const API_DIR = path.resolve(fileURLToPath(import.meta.url), '..', '..');
const WEB_DIR = path.resolve(process.env.WEB_REPO ?? path.join(API_DIR, '..', 'SENSEable'));
const FETCH = !process.argv.includes('--no-fetch');
const VERCEL = process.env.VERCEL_URL_CHECK ?? 'https://senseable-iot.vercel.app';

const readEnv = (f) => { try { return dotenv.parse(fs.readFileSync(path.join(API_DIR, f))); } catch { return {}; } };
const EDGE_ENV = readEnv('.env');
const CLOUD_ENV = readEnv('.env.cloud');
const EDGE_PORT = Number(EDGE_ENV.PORT ?? 4000);

// ── Report ──────────────────────────────────────────────────────────────────
const lines = [];
const counts = { PASS: 0, WARN: 0, FAIL: 0 };
const out = (s = '') => { console.log(s); lines.push(s); };
const section = (t) => out(`\n── ${t} ${'─'.repeat(Math.max(3, 70 - t.length))}`);
function res(level, msg, detail) {
  counts[level] += 1;
  out(`  ${level.padEnd(4)}  ${msg}`);
  if (detail) for (const d of [].concat(detail)) out(`          ${d}`);
}

const sh = (cmd, args, opts = {}) => {
  try {
    return execFileSync(cmd, args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 20_000, ...opts }).trim();
  } catch { return null; }
};
const git = (dir, ...args) => sh('git', ['-C', dir, ...args]);

// newest mtime of tracked files under the given paths (what a build would see)
function newestTracked(dir, paths) {
  const files = (git(dir, 'ls-files', '--', ...paths) ?? '').split('\n').filter(Boolean);
  let newest = 0, which = null;
  for (const f of files) {
    try { const m = fs.statSync(path.join(dir, f)).mtimeMs; if (m > newest) { newest = m; which = f; } } catch { /* deleted */ }
  }
  return { newest, which };
}
const fmt = (ms) => new Date(ms).toLocaleString();

// ── 1. git ──────────────────────────────────────────────────────────────────
section('1  git');
for (const [label, dir] of [['SENSEable-API', API_DIR], ['SENSEable', WEB_DIR]]) {
  if (!fs.existsSync(path.join(dir, '.git'))) { res('FAIL', `${label}: no git repo at ${dir}`); continue; }
  const branch = git(dir, 'rev-parse', '--abbrev-ref', 'HEAD');
  const head = git(dir, 'log', '-1', '--format=%h %s');
  out(`  ${label} @ ${branch}  ${head}`);
  if (branch !== 'cloud-first') res('WARN', `${label} is on '${branch}', not cloud-first (the deployed branch)`);
  const dirty = (git(dir, 'status', '--porcelain') ?? '').split('\n').filter(Boolean);
  if (dirty.length) res('WARN', `${label}: ${dirty.length} uncommitted change(s) — deployed code may not match any commit`, dirty.slice(0, 8));
  else res('PASS', `${label}: working tree clean`);
  for (const remote of ['gitlab', 'origin']) {
    if (!git(dir, 'remote', 'get-url', remote)) continue;
    if (FETCH) sh('git', ['-C', dir, 'fetch', '--quiet', remote, 'cloud-first'], { timeout: 30_000 });
    const lr = git(dir, 'rev-list', '--left-right', '--count', `HEAD...${remote}/cloud-first`);
    if (!lr) { res('WARN', `${label}: no ${remote}/cloud-first to compare (not pushed yet, or unreachable)`); continue; }
    const [ahead, behind] = lr.split(/\s+/).map(Number);
    if (!ahead && !behind) res('PASS', `${label}: same as ${remote}/cloud-first`);
    else res(behind ? 'FAIL' : 'WARN', `${label}: ${ahead} ahead, ${behind} behind ${remote}/cloud-first`,
      behind ? 'someone pushed changes you do not have: git pull before deploying' : 'push when ready');
  }
}

// ── 2/3. databases ──────────────────────────────────────────────────────────
// Connection strings stay inside this process. ssl* parameters are stripped
// and TLS set explicitly (the pooler's chain fails pg's verify-full).
function client(url, cloud) {
  if (!url) return null;
  const u = new URL(url.replace(/^["']|["']$/g, ''));
  for (const k of [...u.searchParams.keys()]) if (k.startsWith('ssl')) u.searchParams.delete(k);
  const tls = cloud && process.env.DRIFT_CLOUD_NO_SSL !== 'true';   // (test databases without TLS)
  return new pg.Client({ connectionString: u.toString(), ssl: tls ? { rejectUnauthorized: false } : undefined,
    connectionTimeoutMillis: 15_000, query_timeout: 30_000 });
}
async function withDb(label, url, cloud, fn) {
  const c = client(url, cloud);
  if (!c) { res('FAIL', `${label}: owner connection string not found in ${cloud ? '.env.cloud' : '.env'}`); return null; }
  try { await c.connect(); return await fn(c); }
  catch (e) { res('FAIL', `${label}: ${e.message.replace(/postgres(ql)?:\/\/\S+/g, '<url>')}`); return null; }
  finally { await c.end().catch(() => {}); }
}

const SNAP = {
  migrations: 'SELECT name FROM pgmigrations ORDER BY name',
  columns: `SELECT table_name || '.' || column_name || ' ' || data_type || CASE WHEN is_nullable = 'NO' THEN ' not null' ELSE '' END AS k
              FROM information_schema.columns WHERE table_schema = 'public' AND table_name <> 'pgmigrations'`,
  enums: `SELECT t.typname || ' = ' || string_agg(e.enumlabel, ',' ORDER BY e.enumlabel) AS k
            FROM pg_type t JOIN pg_enum e ON e.enumtypid = t.oid JOIN pg_namespace n ON n.oid = t.typnamespace
           WHERE n.nspname = 'public' GROUP BY t.typname`,
  functions: `SELECT p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ') #' || left(md5(pg_get_functiondef(p.oid)), 10) AS k
                FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
               WHERE n.nspname = 'public' AND p.prokind = 'f'
                 AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = p.oid AND d.deptype = 'e')`,
  policies: `SELECT tablename || ':' || policyname || ' using(' || coalesce(qual, '') || ') check(' || coalesce(with_check, '') || ')' AS k
               FROM pg_policies WHERE schemaname = 'public'`,
  rls: `SELECT c.relname || ' rls=' || c.relrowsecurity AS k FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = 'public' AND c.relkind = 'r'`,
  indexes: `SELECT indexname || ': ' || regexp_replace(indexdef, '^CREATE (UNIQUE )?INDEX \\S+ ON ', '\\1') AS k
              FROM pg_indexes WHERE schemaname = 'public'`,
};
async function snapshot(c) {
  const s = {};
  for (const [k, q] of Object.entries(SNAP)) s[k] = new Set((await c.query(q)).rows.map((r) => r.k ?? r.name));
  // Global settings rows (migration 032), e.g. the PWM driver delay. Absent
  // before that migration.
  s.settings = (await c.query(`SELECT to_regclass('public.settings') AS t`)).rows[0].t
    ? Object.fromEntries((await c.query("SELECT key, value::text AS v FROM settings")).rows.map((r) => [r.key, r.v]))
    : null;
  return s;
}
const cloud = await withDb('Supabase', CLOUD_ENV.CLOUD_DATABASE_URL_OWNER, true, snapshot);
const edge = await withDb('laptop DB', EDGE_ENV.DATABASE_URL_OWNER, false, snapshot);

section('2  migrations');
const files = fs.readdirSync(path.join(API_DIR, 'db/migrations')).filter((f) => /\.(c|m)?js$/.test(f))
  .map((f) => f.replace(/\.(c|m)?js$/, '')).sort();
out(`  ${files.length} migration files; newest ${files.at(-1)}`);
for (const [label, snap] of [['Supabase', cloud], ['laptop DB', edge]]) {
  if (!snap) continue;
  const missing = files.filter((f) => !snap.migrations.has(f));
  const unknown = [...snap.migrations].filter((m) => !files.includes(m));
  if (!missing.length && !unknown.length) res('PASS', `${label}: all ${files.length} applied`);
  if (missing.length) res('FAIL', `${label}: ${missing.length} not applied`, [...missing,
    label === 'Supabase' ? 'npx --yes node-pg-migrate ... (cloud FIRST, then the laptop)' : 'apply after Supabase']);
  if (unknown.length) res('FAIL', `${label}: applied migrations with no file here (pull first?)`, unknown);
}

section('3  schema: Supabase vs laptop DB');
if (cloud && edge) {
  for (const k of ['columns', 'enums', 'functions', 'policies', 'rls', 'indexes']) {
    const onlyCloud = [...cloud[k]].filter((x) => !edge[k].has(x)).sort();
    const onlyEdge = [...edge[k]].filter((x) => !cloud[k].has(x)).sort();
    if (!onlyCloud.length && !onlyEdge.length) { res('PASS', `${k}: identical (${cloud[k].size})`); continue; }
    res('FAIL', `${k}: ${onlyCloud.length + onlyEdge.length} difference(s)`, [
      ...onlyCloud.slice(0, 10).map((x) => `only on Supabase:  ${x}`),
      ...onlyEdge.slice(0, 10).map((x) => `only on laptop DB: ${x}`),
      ...(onlyCloud.length + onlyEdge.length > 20 ? ['…'] : []),
    ]);
  }
} else res('WARN', 'skipped: needs both databases');

// ── 4. settings ─────────────────────────────────────────────────────────────
section('4  settings that change behaviour');
const flag = (env, k, def) => (env[k] ?? def);
const claim = flag(EDGE_ENV, 'CLAIM_ON_CONNECT', 'false');
res(claim === 'true' ? 'FAIL' : 'PASS', `CLAIM_ON_CONNECT=${claim} (laptop)`,
  claim === 'true' ? 'claim mode pins boards to whichever org is open on the laptop (the 17 Nov routing bug)' : undefined);
const strict = flag(EDGE_ENV, 'INGEST_STRICT_TENANT', 'true');
res(strict === 'false' ? 'FAIL' : 'PASS', `INGEST_STRICT_TENANT=${strict} (laptop)`);
out(`        AUTO_PROVISION=${flag(EDGE_ENV, 'AUTO_PROVISION', 'true')}  SYNC_INTERVAL_MS=${flag(CLOUD_ENV, 'SYNC_INTERVAL_MS', flag(EDGE_ENV, 'SYNC_INTERVAL_MS', '(default)'))}  SYNC_ENABLED=${flag(CLOUD_ENV, 'SYNC_ENABLED', '(default)')}  on-site sign-in=${EDGE_ENV.LOCAL_LOGIN_PASSWORD ? 'on' : 'off'}`);
// Global settings must be identical on both databases: the PWM correction on
// Vercel and on the laptop has to use the same driver delay.
if (cloud?.settings && edge?.settings) {
  const keys = [...new Set([...Object.keys(cloud.settings), ...Object.keys(edge.settings)])].sort();
  const diff = keys.filter((k) => cloud.settings[k] !== edge.settings[k]);
  if (diff.length) {
    res('FAIL', 'global settings differ between Supabase and the laptop DB', [
      ...diff.map((k) => `${k}: Supabase ${cloud.settings[k] ?? '(missing)'}, laptop ${edge.settings[k] ?? '(missing)'}`),
      'change it on Supabase only; the sync worker copies it to the laptop within one pass']);
  } else if (['driver_delay_us', 'min_off_us'].some((k) => cloud.settings[k] == null)) {
    res('FAIL', 'driver_delay_us or min_off_us is missing from the settings table: PWM commands will be refused');
  } else res('PASS', `settings identical (driver_delay_us = ${cloud.settings.driver_delay_us} µs, min_off_us = ${cloud.settings.min_off_us} µs)`);
}
try { const h = new URL(EDGE_ENV.MQTT_LOCAL_URL ?? '').hostname; out(`        local broker host: ${h || '(not set)'}`); } catch { out('        local broker host: (not set)'); }
for (const f of fs.readdirSync(API_DIR).filter((f) => /^\.env.*\.bak/.test(f))) {
  const tracked = git(API_DIR, 'ls-files', '--error-unmatch', f);
  if (tracked !== null) res('FAIL', `${f} is tracked by git — it holds credentials`);
}

// ── 5. builds ───────────────────────────────────────────────────────────────
section('5  builds');
const distIndex = path.join(WEB_DIR, 'dist', 'index.html');
const webSrc = newestTracked(WEB_DIR, ['src', 'index.html', 'vite.config.js', 'package.json']);
if (!fs.existsSync(distIndex)) res('WARN', 'SENSEable/dist: not built');
else {
  const built = fs.statSync(distIndex).mtimeMs;
  if (webSrc.newest > built) res('FAIL', 'dashboard build is older than its source', `rebuilt ${fmt(built)}; ${webSrc.which} changed ${fmt(webSrc.newest)} — npm run build`);
  else res('PASS', `dashboard build is current (${fmt(built)})`);
  const staticDir = path.resolve(API_DIR, EDGE_ENV.STATIC_DIR ?? 'public');
  const siteIndex = path.join(staticDir, 'index.html');
  if (!fs.existsSync(siteIndex)) res('WARN', `on-site dashboard: nothing at ${staticDir} (the laptop serves no dashboard)`);
  else if (path.resolve(staticDir) === path.resolve(WEB_DIR, 'dist')) res('PASS', 'on-site dashboard is served straight from SENSEable/dist');
  else if (fs.readFileSync(siteIndex, 'utf8') === fs.readFileSync(distIndex, 'utf8')) res('PASS', 'on-site dashboard copy matches the build');
  else res('FAIL', 'on-site dashboard copy differs from the build (stale during an outage)',
    `rm -rf ${path.relative(API_DIR, staticDir) || '.'} && cp -r ${WEB_DIR}/dist ${staticDir}`);
}
const zip = path.join(API_DIR, 'dist', 'senseable-bridge.zip');
const lambdaSrc = newestTracked(API_DIR, ['src', 'lambda', 'db/pool.js', 'package.json']);
if (!fs.existsSync(zip)) res('WARN', 'Lambda zip not built (bash lambda/build.sh)');
else {
  const z = fs.statSync(zip).mtimeMs;
  const sha = createHash('sha256').update(fs.readFileSync(zip)).digest('base64');
  if (lambdaSrc.newest > z) res('FAIL', 'Lambda zip is older than its source', `built ${fmt(z)}; ${lambdaSrc.which} changed ${fmt(lambdaSrc.newest)} — rebuild and upload`);
  else res('PASS', `Lambda zip is current (${fmt(z)})`);
  const fn = EDGE_ENV.LAMBDA_FUNCTION ?? CLOUD_ENV.LAMBDA_FUNCTION;
  const live = fn ? sh('aws', ['lambda', 'get-function-configuration', '--function-name', fn, '--query', 'CodeSha256', '--output', 'text']) : null;
  if (live) res(live === sha ? 'PASS' : 'FAIL', live === sha ? 'Lambda runs this zip' : 'Lambda runs a DIFFERENT zip — upload dist/senseable-bridge.zip');
  else out(`        zip SHA-256 ${sha}\n        compare with AWS console → Lambda → your bridge → Code → "SHA256 hash"`);
}

// ── 6. live ─────────────────────────────────────────────────────────────────
section('6  live services');
const active = sh('systemctl', ['--user', 'is-active', 'senseable-edge']);
if (active !== 'active') res('FAIL', `edge service is ${active ?? 'unknown'}`);
else {
  const since = sh('systemctl', ['--user', 'show', 'senseable-edge', '-p', 'ActiveEnterTimestamp', '--value']);
  const started = since ? Date.parse(since.replace(/ [A-Z]{2,5}$/, '')) : NaN;
  const edgeSrc = newestTracked(API_DIR, ['src', 'db/pool.js']);
  if (Number.isFinite(started) && edgeSrc.newest > started + 1000)
    res('FAIL', 'edge is running OLD code: restarted before the last code change',
      [`started ${fmt(started)}; ${edgeSrc.which} changed ${fmt(edgeSrc.newest)}`, 'systemctl --user restart senseable-edge']);
  else res('PASS', `edge service active${Number.isFinite(started) ? ` since ${fmt(started)}` : ''}`);
}
async function get(url, headers = {}) {
  try {
    const r = await fetch(url, { headers, signal: AbortSignal.timeout(15_000) });
    let body = null; try { body = await r.json(); } catch { /* not json */ }
    return { status: r.status, body };
  } catch (e) { return { status: 0, error: e.cause?.code ?? e.message }; }
}
const eh = await get(`http://localhost:${EDGE_PORT}/api/health`);
if (eh.status !== 200) res('FAIL', `edge /api/health: ${eh.status || eh.error}`);
else {
  const m = eh.body?.mqtt ?? {};
  const brokers = Object.entries(m.brokers ?? m).filter(([, v]) => v && typeof v === 'object' && 'connected' in v)
    .map(([k, v]) => `${k}=${v.connected ? 'connected' : 'DOWN'}`);
  res('PASS', `edge /api/health ok${brokers.length ? ` (${brokers.join(', ')})` : ''}`);
}
const vh = await get(`${VERCEL}/api/health`);
res(vh.status === 200 ? 'PASS' : 'FAIL', `Vercel /api/health: ${vh.status || vh.error}`,
  vh.status === 402 ? 'Vercel project paused (plan limit)' : undefined);
res(sh('pgrep', ['-f', 'scripts/sync.js']) ? 'PASS' : 'WARN', `sync worker ${sh('pgrep', ['-f', 'scripts/sync.js']) ? 'running' : 'NOT running (outage data will not reach the cloud)'}`);

// Every read route must exist on BOTH tiers. Unauthenticated, Vercel answers
// 401 for a route it has and 404 for one it lacks; the edge answers 400 (no
// org) or 200. A 404 means that tier runs older code than this checkout.
const ROUTES = ['devices', 'notifications', 'commands', 'formulas', 'map-sensors', 'map-profiles', 'sensor-profiles', 'readings', 'actuations'];
for (const [tier, base] of [['edge', `http://localhost:${EDGE_PORT}`], ['vercel', VERCEL]]) {
  const missing = [];
  let reached = 0;
  for (const r of ROUTES) {
    const x = await get(`${base}/api/${r}`);
    if (x.status) reached += 1;
    if (x.status === 404) missing.push(r);
  }
  if (!reached) res('WARN', `${tier}: routes not checked (unreachable)`);
  else if (missing.length) res('FAIL', `${tier} lacks route(s) this checkout has: ${missing.join(', ')}`,
    tier === 'vercel' ? 'redeploy: npx vercel --prod (from SENSEable)' : 'restart the edge');
  else res('PASS', `${tier}: all ${ROUTES.length} read routes present`);
}

// Which SOURCE each site is serving. Every build stamps a fingerprint of the
// dashboard source into its page (<meta name="senseable-source">, computed by
// sourceFingerprint() in SENSEable/vite.config.js). Comparing the bundle's file
// names doesn't work: Vercel builds with its own env vars, so identical source
// gets a different hash there. On 23 Nov a browser kept running an old bundle
// across several deploys; this catches a site still serving old source.
async function page(url) {
  try {
    const r = await fetch(url, { signal: AbortSignal.timeout(15_000), headers: { 'Cache-Control': 'no-cache' } });
    return { status: r.status, text: r.ok ? await r.text() : null };
  } catch (e) { return { status: 0, error: e.cause?.code ?? e.message }; }
}
let want = null;
try {
  const vc = await import(pathToFileURL(path.join(WEB_DIR, 'vite.config.js')).href);
  want = vc.sourceFingerprint?.(WEB_DIR) ?? null;
} catch (e) { res('WARN', `source fingerprint not computed: ${e.message}`); }
if (want) {
  for (const [tier, url, fix] of [
    ['Vercel', `${VERCEL}/`, 'npx vercel --prod (from SENSEable), then reload the page'],
    ['laptop', `http://localhost:${EDGE_PORT}/`, `npm run build (in SENSEable), then rm -rf public && cp -r ${WEB_DIR}/dist public && systemctl --user restart senseable-edge`],
  ]) {
    const pg = await page(url);
    if (pg.text == null) { res('WARN', `${tier}: dashboard page not reachable (${url}: ${pg.status || pg.error})`); continue; }
    const got = pg.text.match(/<meta name="senseable-source" content="([0-9a-f]+)"/)?.[1];
    if (!got) res('FAIL', `${tier} serves a dashboard built before source stamping (older than this checkout)`, fix);
    else if (got === want) res('PASS', `${tier} serves the current dashboard source (${want})`);
    else res('FAIL', `${tier} serves DIFFERENT dashboard source than this checkout`,
      [`serving ${got}, checkout is ${want}`, fix]);
  }
}

// ── 7. mirrors and mock data ────────────────────────────────────────────────
section('7  mirrors and mock data');
// (a) Organization configuration: the edge runs the cloud's functions, copied
// between MIRROR markers. Any difference, one character, is a FAIL.
const region = (file, name) => {
  try {
    const txt = fs.readFileSync(file, 'utf8');
    const m = txt.match(new RegExp(`// ═══ MIRROR BEGIN ${name} ═══[\\s\\S]*?// ═══ MIRROR END ${name} ═══\\n`));
    return m ? m[0] : null;
  } catch { return null; }
};
const edgeCfg = path.join(API_DIR, 'src', 'config.js');
for (const [name, cloudFile] of [['config-reads', 'api/_read.js'], ['config-writes-1', 'api/_write.js'], ['config-writes-2', 'api/_write.js']]) {
  const a = region(path.join(WEB_DIR, cloudFile), name);
  const b = region(edgeCfg, name);
  if (!a || !b) res('FAIL', `mirror '${name}': markers missing (${!a ? `SENSEable/${cloudFile}` : 'src/config.js'})`);
  else if (a === b) res('PASS', `mirror '${name}': SENSEable/${cloudFile} = src/config.js`);
  else {
    const la = a.split('\n'), lb = b.split('\n');
    const i = la.findIndex((l, k) => l !== lb[k]);
    res('FAIL', `mirror '${name}' differs between the tiers: the laptop and Vercel would disagree`,
      [`first difference, line ${i + 1} of the region:`, `  cloud: ${la[i] ?? '(end)'}`, `  edge:  ${lb[i] ?? '(end)'}`,
       `copy the region from SENSEable/${cloudFile} into src/config.js unchanged`]);
  }
}

// (b) Command builders: comments may differ, behaviour may not. Build the same
// commands with both and compare everything but the per-call cid/ts/t0.
try {
  const edgeB = await import(pathToFileURL(path.join(API_DIR, 'src', 'commands.js')).href);
  const cloudB = await import(pathToFileURL(path.join(WEB_DIR, 'api', '_commands.js')).href);
  const ctx = { tid: 't-1', nid: 'NODE-ABCDEF' };
  const D = { driverDelayUs: 327, minOffUs: 180 };
  const cases = [
    ['actuate', { port: 1, mode: 'bin', state: 1, dur: 0 }],
    ['actuate', { port: 'OUT3', mode: 'pwm', level: 50, freq: 100, dur: 5000, ...D }],
    ['actuate', { port: 2, mode: 'pwm', level: '25', freq: '500', ...D }],
    ['actuate', { port: 2, mode: 'pwm', level: 0, freq: 100, state: 0, ...D }],
    ['actuate', { port: 2, mode: 'pwm', level: 100, freq: 1000, ...D }],
    ['actuate', { port: 2, mode: 'pwm', level: 99, freq: 100, ...D }],
    ['actuate', { port: 2, mode: 'pwm', level: 5, freq: 200, ...D }],
    ['actuate', { port: 2, mode: 'pwm', level: 50, ...D }],
    ['actuate', { port: 2, mode: 'pwm', duty: 128, freq: 100, ...D }],
    ['actuate', { port: 2, mode: 'pwm', level: 50, freq: 100 }],
    ['actuate', { port: 2, mode: 'pwm', level: 95, freq: 500, ...D }],
    ['actuate', { port: 2, mode: 'pwm', level: 50, freq: 100, driverDelayUs: 327 }],
    ['actuate', { port: 2, mode: 'pwm', level: 50, freq: 1000, driverDelayUs: 327, minOffUs: 700 }],
    ['actuate', { port: 4, mode: 'bin', state: 0, freq: 10 }],
    ['actuate', { port: 9, mode: 'bin', state: 1 }],
    ['bus_recovery', { busId: 1 }],
    ['sensor_port_up', { chip: 0, ch: 3 }],
    ['sensor_port_down', { chip: 1, ch: 0 }],
    ['set_interval', { ms: 60000 }],
    ['set_interval', { ms: 10 }],
  ];
  const run = (b, a, p) => {
    try {
      const out = { ...b.buildCommand(a, ctx, p) };
      delete out.cid; delete out.ts; delete out.t0;
      return JSON.stringify(out);
    } catch (e) { return `throws: ${e.message}`; }
  };
  const diffs = cases.filter(([a, p]) => run(edgeB, a, p) !== run(cloudB, a, p));
  if (!diffs.length) res('PASS', `command builders agree on ${cases.length} cases (edge src/commands.js = cloud api/_commands.js)`);
  else res('FAIL', 'command builders DIFFER: a command from Vercel and from the laptop would not match',
    diffs.slice(0, 4).map(([a, p]) => `${a} ${JSON.stringify(p)}: edge ${run(edgeB, a, p)} | cloud ${run(cloudB, a, p)}`));
} catch (e) { res('WARN', `command builders not compared: ${e.message}`); }

// (c) No mock or demo data anywhere the dashboard can reach. It used to seed
// pages (calibration formulas flashed in before the real ones loaded), list
// demo log-ins on the sign-in page and preview fabricated command packets.
const mockHits = [];
if (fs.existsSync(path.join(WEB_DIR, 'src', 'mockData.js'))) mockHits.push('SENSEable/src/mockData.js exists');
const imp = git(WEB_DIR, 'grep', '-n', '-E', "from ['\"].*mockData['\"]", '--', 'src', 'api');
if (imp) mockHits.push(...imp.split('\n').map((l) => `imports mock data: ${l}`));
if (fs.existsSync(path.join(API_DIR, 'db', 'seed_hw.sql'))) mockHits.push('db/seed_hw.sql exists (writes fake calibration and map placements)');
const MOCK_MARKERS = ['mariz@aquatech.ph', 'designer123', 'operator123', '20.0199576', 'Try a demo account', '<resolved server-side>'];
const assetsDir = path.join(WEB_DIR, 'dist', 'assets');
const distJs = fs.existsSync(assetsDir) ? fs.readdirSync(assetsDir).filter((f) => f.endsWith('.js')) : [];
for (const f of distJs) {
  const txt = fs.readFileSync(path.join(assetsDir, f), 'utf8');
  for (const m of MOCK_MARKERS) if (txt.includes(m)) mockHits.push(`dist/assets/${f} contains "${m}"`);
}
// A build made without SENSEable/.env has no Supabase address compiled in, and
// the app stops at startup (blank page) on whichever site serves it.
if (distJs.length && !distJs.some((f) => fs.readFileSync(path.join(assetsDir, f), 'utf8').includes('.supabase.co'))) {
  res('FAIL', 'dashboard build has no Supabase URL compiled in: it renders a blank page',
    'build it with SENSEable/.env present (VITE_SUPABASE_URL, VITE_SUPABASE_PUBLISHABLE_KEY): npm run build');
}
if (mockHits.length) res('FAIL', 'mock/demo data can reach the dashboard', mockHits.slice(0, 8));
else res('PASS', 'no mock or demo data in the dashboard source, build or seeds');

// ── Summary ─────────────────────────────────────────────────────────────────
section('summary');
const verdict = counts.FAIL ? 'FAIL' : 'PASS';
out(`  ${verdict}  ${counts.PASS} pass, ${counts.WARN} warn, ${counts.FAIL} fail   (${new Date().toLocaleString()})`);
try {
  const dir = path.join(API_DIR, 'runs', 'drift');
  fs.mkdirSync(dir, { recursive: true });
  const file = path.join(dir, `drift-${new Date().toISOString().replace(/[:.]/g, '-')}.txt`);
  fs.writeFileSync(file, lines.join('\n') + '\n');
  console.log(`  report saved: ${path.relative(API_DIR, file)}`);
} catch { /* report is a convenience */ }
process.exit(counts.FAIL ? 1 : 0);
