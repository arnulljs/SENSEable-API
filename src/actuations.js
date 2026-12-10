// actuations.js ─ actuation history (mirror of SENSEable/api/_read.js
// readActuations; keep the two identical). All the logic lives in the database
// function actuation_history() (migration 029), so the cloud and the edge
// return the same rows. `client` must be tenant-scoped (withTenant): the
// function is SECURITY INVOKER and row-level security does the scoping.
//
// ?device=slug:NODE-…  (optional; every node of the org when omitted)
// &port=3 | OUT3       (optional)
// &since=<ISO>&until=<ISO>&limit=<1..5000, default 500>
export const ACTUATION_LIMIT = 5000;

function bad(msg) { const e = new Error(msg); e.status = 400; return e; }

const iso = (t) => (t ? new Date(t).toISOString() : null);
const num = (v) => (v == null ? null : Number(v));

export async function readActuations(client, { device, port, since, until, limit, offset } = {}) {
  const from = since ? new Date(since) : null;
  const to = until ? new Date(until) : null;
  if ((from && Number.isNaN(from.getTime())) || (to && Number.isNaN(to.getTime()))) {
    throw bad('since and until must be ISO times');
  }
  let portNo = null;
  if (port != null && port !== '') {
    portNo = Number(String(port).replace(/^out/i, ''));
    if (!Number.isInteger(portNo) || portNo < 1 || portNo > 8) throw bad('port must be 1..8 (or OUT1..OUT8)');
  }
  let lim = 500;
  if (limit != null && limit !== '') {
    lim = Number(limit);
    if (!Number.isInteger(lim) || lim < 1) throw bad('limit must be a positive integer');
    lim = Math.min(lim, ACTUATION_LIMIT);
  }
  // Paging: `offset` skips the newest rows. The history function itself stops
  // at ACTUATION_LIMIT rows, so pages reach back that far and no further.
  const off = offset == null || offset === '' ? 0 : Number(offset);
  if (!Number.isInteger(off) || off < 0) throw bad('offset must be a whole number >= 0');

  // A device that is not this org's (or does not exist) must give NO rows,
  // never "all devices": the function treats a NULL device as "every node".
  let deviceId = null;
  if (device) {
    const nodeId = String(device).includes(':') ? String(device).split(':').slice(1).join(':') : String(device);
    const { rows } = await client.query('SELECT device_id FROM devices WHERE node_id = $1', [nodeId]);
    if (!rows.length) return { count: 0, total: 0, offset: off, actuations: [] };
    deviceId = rows[0].device_id;
  }

  const { rows } = await client.query(
    // level_pct (what the operator asked for) and the frequency sent come from
    // the command row itself (migration 032), next to the derived history.
    `SELECT h.*, c.level_pct, (c.payload->>'freq')::smallint AS freq
       FROM actuation_history($1, $2, $3, $4, $5) h
       JOIN commands c ON c.command_id = h.command_id
      ORDER BY h.sent_at DESC, h.cid DESC
      OFFSET $6`,
    [deviceId, portNo, from ? from.toISOString() : null, to ? to.toISOString() : null,
     Math.min(off + lim, ACTUATION_LIMIT), off]);
  // One history row per actuate command (actuation_history's base set), so the
  // total is a plain count over the same filters.
  const { rows: [{ n: total }] } = await client.query(
    `SELECT count(*)::int AS n FROM commands
      WHERE action = 'actuate'
        AND ($1::uuid IS NULL OR device_id = $1) AND ($2::int IS NULL OR port = $2)
        AND created_at >= coalesce($3::timestamptz, '-infinity')
        AND created_at <= coalesce($4::timestamptz, 'infinity')`,
    [deviceId, portNo, from ? from.toISOString() : null, to ? to.toISOString() : null]);

  return {
    count: rows.length, total, offset: off,
    actuations: rows.map((r) => ({
      id: r.command_id,
      cid: r.cid,
      nodeId: r.node_id,
      deviceName: r.device_name,
      output: r.port == null ? null : `OUT${r.port}`,
      actuatorName: r.actuator_name,
      kind: r.kind,                       // 'start' | 'stop'
      mode: r.mode,                       // 'bin' | 'pwm'
      state: r.state,
      duty: r.duty,                       // 0..255 (pwm)
      dutyPct: r.duty_pct,
      levelPct: r.level_pct == null ? null : Number(r.level_pct),   // NULL before the correction (2026-12-02)
      freq: r.freq,
      requestedMs: num(r.requested_ms),   // 0 = hold until the next command
      issuedBy: r.issued_by_name,
      issuedByRole: r.issued_by_role,
      issuedVia: r.issued_via,            // 'cloud' | 'edge' | 'system'
      sentAt: iso(r.sent_at),
      deliveredAt: iso(r.delivered_at),
      startedAt: iso(r.started_at),
      endedAt: iso(r.ended_at),
      ackStatus: r.ack_status,
      ackMessage: r.ack_msg,
      result: r.result,
      complete: r.complete,               // true | false | null (still unknown)
      ranMs: num(r.ran_ms),
      ranSource: r.ran_source,            // 'node clock' | 'ack arrival' | 'so far'
      endedByCid: r.ended_by_cid,
    })),
  };
}
