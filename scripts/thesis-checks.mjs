// thesis-checks.mjs ───────────────────────────────────────────────────────────
// Read-only evidence for thesis questions, straight from a database with the
// owner connection (every organization visible). Runs in a READ ONLY
// transaction: it cannot change anything.
//
//   node --env-file=.env.cloud scripts/thesis-checks.mjs                 # cloud (Supabase)
//   node --env-file=.env scripts/thesis-checks.mjs --local               # edge (laptop Postgres)
//   node --env-file=.env.cloud scripts/thesis-checks.mjs --only tlm,nodes \
//        --tlm-node NODE-5EC404 --windows 2026-11-10T01:38:19+08:00/2026-11-10T01:42:48+08:00,...
//
// Sections (--only cal,tlm,nodes; default all):
//   tlm    Telemetry per window (--windows a/b,c/d or --from/--to; default 8 Nov
//          21:03–22:38 UTC+8), per node and port: windows stored, failed (code 3
//          or raw −9999), warnings, late (stored > 60 s after the node's time:
//          replayed backlog or edge-recovered), edge (origin 'local'), unsynced
//          (still owed to the cloud: only meaningful on the edge), first/last;
//          plus notifications raised in the window. Discovery history is not kept
//          (only each port's latest conn_state), so the current port state is
//          printed for reference, not as proof of the past.
//   cal    Calibration evidence for one port (--node/--board/--port, default
//          NODE-5EC404 / 0x4b / A0) and every formula created on --day (UTC+8):
//          each point "measured (rig)" if it carries millivolts, else "by hand".
//   nodes  Nodes that have a device row in more than one organization (left
//          behind after a node moved), with each row's last-seen time.
//   replay Every outage the database recovered from, over --since/--until
//          (default 1–13 Nov): readings stored more than 60 s after the node's own
//          time are backlog the node buffered and replayed (or, on the cloud,
//          that waited out a bridge outage). They are grouped into batches by
//          when they were stored (a new batch after 120 s of quiet), per node
//          and port: rows, the outage span they cover, when they were stored,
//          and through which tier. Run it on the edge (--local) too: the edge
//          is always connected, so a late row there can only be a node replay.

import pg from 'pg';

const argv = process.argv.slice(2);
const has = (n) => argv.includes(`--${n}`);
const arg = (n, d) => { const i = argv.indexOf(`--${n}`); return i >= 0 ? argv[i + 1] : d; };
const LOCAL = has('local');
const ONLY = arg('only', 'tlm,cal,nodes').split(',');
const SINCE = arg('since', '2026-11-01T00:00:00+08:00');
const UNTIL = arg('until', '2026-11-14T00:00:00+08:00');
const TLM_NODE = arg('tlm-node', null);
const WINDOWS = (arg('windows', null)?.split(',') ?? [`${arg('from', '2026-11-08T13:03:00Z')}/${arg('to', '2026-11-08T14:38:00Z')}`])
  .map((w) => w.split('/'));
const NODE = arg('node', 'NODE-5EC404');
const BOARD = arg('board', '0x4b').toLowerCase();
const PORT = arg('port', 'A0').toUpperCase();
const DAY = arg('day', '2026-11-09');           // calendar day in UTC+8
const local = (t) => (t ? new Date(new Date(t).getTime() + 8 * 3600e3).toISOString().replace('T', ' ').slice(0, 19) + ' +08' : '—');

const url = LOCAL ? (process.env.DATABASE_URL_OWNER ?? process.env.DATABASE_URL) : process.env.CLOUD_DATABASE_URL_OWNER;
if (!url) { console.error(LOCAL ? 'DATABASE_URL_OWNER not set (run with --env-file=.env --local)' : 'CLOUD_DATABASE_URL_OWNER not set (run with --env-file=.env.cloud)'); process.exit(2); }
const ssl = LOCAL ? (process.env.PG_SSL === 'no-verify' ? { rejectUnauthorized: false } : false)
  : (process.env.CLOUD_DB_NO_SSL ? false : { rejectUnauthorized: false });
const c = new pg.Client({ connectionString: url, ssl });
await c.connect();
await c.query('BEGIN READ ONLY');
console.log(`database: ${LOCAL ? 'EDGE (laptop)' : 'CLOUD (Supabase)'}`);

try {
  if (ONLY.includes('tlm')) for (const [FROM, TO] of WINDOWS) {
    console.log(`\n=== Telemetry ${local(FROM)} → ${local(TO)}${TLM_NODE ? `, ${TLM_NODE}` : ''} ===`);
    const { rows: tl } = await c.query(`
      SELECT t.slug, d.node_id, m.i2c_address, p.port_code, p.label,
             count(*)::int                                                  AS windows,
             count(*) FILTER (WHERE r.code = 3 OR r.raw_adc = -9999)::int   AS failed,
             count(*) FILTER (WHERE r.code IN (1, 2))::int                  AS warn,
             count(*) FILTER (WHERE r.received_at - r.ts > interval '60 seconds')::int AS late,
             count(*) FILTER (WHERE r.origin = 'local')::int                AS edge,
             count(*) FILTER (WHERE r.synced = false)::int                  AS unsynced,
             min(r.ts) AS first, max(r.ts) AS last,
             p.conn_state, p.enabled, p.last_code
        FROM readings r
        JOIN ports p   ON p.port_id = r.port_id
        JOIN modules m ON m.module_id = p.module_id
        JOIN devices d ON d.device_id = m.device_id
        JOIN tenants t ON t.tenant_id = d.tenant_id
       WHERE r.ts >= $1 AND r.ts <= $2 AND ($3::text IS NULL OR d.node_id = $3)
       GROUP BY t.slug, d.node_id, m.i2c_address, p.port_code, p.label, p.conn_state, p.enabled, p.last_code
       ORDER BY d.node_id, m.i2c_address, p.port_code`, [FROM, TO, TLM_NODE]);
    if (!tl.length) console.log('  no telemetry stored in this window');
    for (const r of tl) {
      console.log(`  ${r.slug} ${r.node_id} ${r.i2c_address} ${r.port_code} (${r.label}): ${r.windows} windows ` +
        `[late ${r.late}, edge ${r.edge}${LOCAL ? `, unsynced ${r.unsynced}` : ''}], ${r.failed} failed (code 3 / −9999), ${r.warn} warning; ` +
        `${local(r.first)} → ${local(r.last)}   [now: conn_state=${r.conn_state ?? '—'} enabled=${r.enabled} last_code=${r.last_code ?? '—'}]`);
    }
    const { rows: fails } = await c.query(`
      SELECT d.node_id, m.i2c_address, p.port_code, r.ts, r.raw_adc, r.code, r.n, r.origin
        FROM readings r JOIN ports p ON p.port_id = r.port_id
        JOIN modules m ON m.module_id = p.module_id JOIN devices d ON d.device_id = m.device_id
       WHERE r.ts >= $1 AND r.ts <= $2 AND (r.code = 3 OR r.raw_adc = -9999) AND ($3::text IS NULL OR d.node_id = $3)
       ORDER BY r.ts LIMIT 30`, [FROM, TO, TLM_NODE]);
    for (const f of fails) console.log(`    failed: ${local(f.ts)} ${f.node_id} ${f.i2c_address} ${f.port_code} raw=${f.raw_adc} code=${f.code} n=${f.n} origin=${f.origin}`);

    const { rows: no } = await c.query(`
      SELECT t.slug, n.created_at, n.type, n.title, n.message
        FROM notifications n JOIN tenants t ON t.tenant_id = n.tenant_id
       WHERE n.created_at >= $1 AND n.created_at <= $2 ORDER BY n.created_at`, [FROM, TO]);
    console.log(`  notifications in the window: ${no.length}`);
    for (const n of no) console.log(`    ${local(n.created_at)} ${n.slug} [${n.type}] ${n.title}: ${n.message}`);
  }

  if (ONLY.includes('cal')) {
    console.log(`\n=== Calibration for ${NODE} ${BOARD} ${PORT} ===`);
    const pts = (cal) => {
      if (!cal) return '    no calibration record (saved before records existed, or a typed-in expression)';
      const p = (cal.points ?? []).map((x, i) =>
        `      point ${i + 1}: unit=${x.unit} raw=${x.raw_adc} → ${x.millivolts != null ? `measured (rig, ${x.millivolts} mV)` : 'entered by hand'}`);
      return [`    method=${cal.method} rig_id=${cal.rig_id ?? '—'} r2=${cal.r2 ?? '—'} calibrated_at=${cal.calibrated_at ? local(cal.calibrated_at) : '—'}`, ...p].join('\n');
    };
    const { rows: asg } = await c.query(`
      SELECT t.slug, f.label, f.expression, f.created_at, f.calibration
        FROM ports p JOIN modules m ON m.module_id = p.module_id
        JOIN devices d ON d.device_id = m.device_id JOIN tenants t ON t.tenant_id = d.tenant_id
        LEFT JOIN calibration_formulas f ON f.formula_id = p.formula_id
       WHERE d.node_id = $1 AND lower(m.i2c_address) = $2 AND upper(p.port_code) = $3`, [NODE, BOARD, PORT]);
    if (!asg.length) console.log('  port not found');
    for (const a of asg) {
      console.log(`  ${a.slug}: assigned formula ${a.label ? `"${a.label}" = ${a.expression}, created ${local(a.created_at)}` : 'none'}`);
      if (a.label) console.log(pts(a.calibration));
    }
    const { rows: day } = await c.query(`
      SELECT t.slug, f.label, f.expression, f.created_at, f.calibration
        FROM calibration_formulas f JOIN tenants t ON t.tenant_id = f.tenant_id
       WHERE f.created_at >= ($1::date - interval '8 hours') AND f.created_at < ($1::date + interval '16 hours')
       ORDER BY f.created_at`, [DAY]);
    console.log(`  formulas created on ${DAY} (UTC+8): ${day.length}`);
    for (const f of day) console.log(`   ${local(f.created_at)} ${f.slug} "${f.label}" = ${f.expression}\n${pts(f.calibration)}`);
  }

  if (ONLY.includes('nodes')) {
    console.log('\n=== Nodes with a device row in more than one organization ===');
    const { rows: dup } = await c.query(`
      SELECT d.node_id, t.slug, d.name, d.last_seen
        FROM devices d JOIN tenants t ON t.tenant_id = d.tenant_id
       WHERE d.node_id IN (SELECT node_id FROM devices GROUP BY node_id HAVING count(*) > 1)
       ORDER BY d.node_id, d.last_seen DESC NULLS LAST`);
    if (!dup.length) console.log('  none: every node is listed in exactly one organization');
    for (const d of dup) console.log(`  ${d.node_id}  ${d.slug}  "${d.name}"  last seen ${local(d.last_seen)}`);
  }
  if (ONLY.includes('replay')) {
    console.log(`\n=== Replayed backlog ${local(SINCE)} → ${local(UNTIL)}${TLM_NODE ? `, ${TLM_NODE}` : ''} ===`);
    const { rows: rb } = await c.query(`
      WITH late AS (
        SELECT d.node_id, m.i2c_address, p.port_code, r.ts, r.received_at, r.origin
          FROM readings r JOIN ports p ON p.port_id = r.port_id
          JOIN modules m ON m.module_id = p.module_id JOIN devices d ON d.device_id = m.device_id
         WHERE r.ts >= $1 AND r.ts < $2 AND ($3::text IS NULL OR d.node_id = $3)
           AND r.received_at - r.ts > interval '60 seconds'),
      marked AS (
        SELECT *, CASE WHEN received_at - lag(received_at) OVER w > interval '120 seconds'
                       OR lag(received_at) OVER w IS NULL THEN 1 ELSE 0 END AS brk
          FROM late WINDOW w AS (PARTITION BY node_id, i2c_address, port_code ORDER BY received_at)),
      batched AS (
        SELECT *, sum(brk) OVER (PARTITION BY node_id, i2c_address, port_code ORDER BY received_at) AS b FROM marked)
      SELECT node_id, i2c_address, port_code, b, count(*)::int AS rows,
             min(ts) AS from_ts, max(ts) AS to_ts, min(received_at) AS stored_from, max(received_at) AS stored_to,
             count(*) FILTER (WHERE origin = 'local')::int AS via_edge
        FROM batched GROUP BY node_id, i2c_address, port_code, b
       ORDER BY min(received_at)`, [SINCE, UNTIL, TLM_NODE]);
    if (!rb.length) console.log('  no replayed backlog stored in this range');
    let total = 0;
    for (const r of rb) {
      total += r.rows;
      const span = (new Date(r.to_ts) - new Date(r.from_ts)) / 1000;
      const lag = Math.round((new Date(r.stored_from) - new Date(r.to_ts)) / 1000);
      console.log(`  ${r.node_id} ${r.i2c_address} ${r.port_code}: ${String(r.rows).padStart(4)} rows covering ${local(r.from_ts)} → ${local(r.to_ts)} ` +
        `(${Math.round(span)} s), stored ${local(r.stored_from)} → ${local(r.stored_to)} (${lag >= 0 ? `first stored ${lag} s after its last reading` : 'interleaved'})` +
        `${r.via_edge ? `, ${r.via_edge} via edge` : ''}`);
    }
    console.log(`  ${rb.length} batches, ${total} replayed rows stored`);
  }
} finally {
  await c.query('ROLLBACK');
  await c.end();
}
