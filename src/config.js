// config.js ─ organization configuration on the EDGE, mirroring the cloud.
//
// Formulas, sensor profiles, notifications, map placements and port settings
// used to be served from a cache filled once at boot and never filtered by
// organization. So the on-site dashboard listed EVERY organization's formulas,
// and anything created on the cloud (synced into this database behind the
// cache's back) did not appear here until a restart. Edits made here went
// through different SQL from the cloud's, and some routes did not exist here.
//
// Now each request runs the cloud tier's own functions, copied byte for byte
// between the MIRROR markers below from SENSEable/api/_read.js and _write.js,
// inside withTenant() (row-level security, same as the cloud's
// withTenantScope). scripts/drift-check.mjs fails if any region differs.
// Change the cloud file first, then copy the region here unchanged.
import { fmtTs, deviceKey } from './store.js';

const bad = (status, message) => Object.assign(new Error(message), { status });

// The frontend's device id is `${slug}:${nodeId}`; the database stores node_id.
const nodeIdOf = (deviceId) => String(deviceId ?? '').split(':').slice(1).join(':');

// ═══ MIRROR BEGIN config-reads ═══ byte-identical copy in SENSEable-API src/config.js;
// scripts/drift-check.mjs fails if the two differ. Edit both or neither.
export async function readNotifications(client, { tenantSlug = null } = {}) {
  const filter = tenantSlug ? 'AND t.slug = $1' : '';
  const params = tenantSlug ? [tenantSlug] : [];
  const { rows } = await client.query(`
    SELECT n.notification_id, n.type, n.title, n.message, n.is_read,
           n.created_at, t.slug
    FROM notifications n JOIN tenants t ON t.tenant_id = n.tenant_id
    WHERE n.deleted_at IS NULL ${filter}
    ORDER BY n.created_at DESC`, params);
  return rows.map((n) => ({
    id: n.notification_id, tenantId: n.slug, type: n.type,
    title: n.title, message: n.message,
    time: fmtTs(new Date(n.created_at)), read: n.is_read,
    createdAt: new Date(n.created_at).getTime(),   // for filtering and sorting
  }));
}

export async function readFormulas(client, { tenantSlug = null } = {}) {
  const filter = tenantSlug ? 'WHERE t.slug = $1' : '';
  const params = tenantSlug ? [tenantSlug] : [];
  const { rows } = await client.query(`
    SELECT f.formula_id, f.label, f.expression, f.calibration, t.slug
    FROM calibration_formulas f JOIN tenants t ON t.tenant_id = f.tenant_id
    ${filter}
    ORDER BY f.created_at`, params);
  return rows.map((f) => ({
    id: f.formula_id, tenantId: f.slug, label: f.label, formula: f.expression,
    calibration: f.calibration ?? null,   // how it was obtained (migration 021)
  }));
}

export async function readSensorProfiles(client, { tenantSlug = null } = {}) {
  const filter = tenantSlug ? 'WHERE t.slug = $1' : '';
  const params = tenantSlug ? [tenantSlug] : [];
  const { rows } = await client.query(`
    SELECT p.profile_id, p.name, p.label, p.unit, p.range_min, p.range_max,
           p.safe_min, p.safe_max, t.slug
    FROM sensor_profiles p JOIN tenants t ON t.tenant_id = p.tenant_id
    ${filter}`, params);
  return rows.map((p) => ({
    id: p.profile_id, tenantId: p.slug, name: p.name, label: p.label, unit: p.unit,
    rangeMin: p.range_min, rangeMax: p.range_max,
    safeMin: p.safe_min, safeMax: p.safe_max,
  }));
}

export async function readMapSensors(client, { tenantSlug = null } = {}) {
  const filter = tenantSlug ? 'WHERE t.slug = $1' : '';
  const params = tenantSlug ? [tenantSlug] : [];
  const { rows } = await client.query(`
    SELECT ms.map_sensor_id, ms.x, ms.y, t.slug,
           d.node_id, m.i2c_address, p.port_code
    FROM map_sensors ms
    JOIN tenants t ON t.tenant_id = ms.tenant_id
    JOIN ports   p ON p.port_id   = ms.port_id
    JOIN modules m ON m.module_id = p.module_id
    JOIN devices d ON d.device_id = m.device_id
    ${filter}`, params);
  return rows.map((r) => ({
    id: r.map_sensor_id, x: r.x, y: r.y, tenantId: r.slug,
    deviceId: deviceKey(r.slug, r.node_id),
    moduleId: r.i2c_address,
    portId: r.port_code,
  }));
}

// Saved map layouts ("Save as Profile" on the Interactive Map), shared by the
// whole organization. `layout` is the canvas snapshot {sensors, shapes, ...}.
export async function readMapProfiles(client, { tenantSlug = null } = {}) {
  const filter = tenantSlug ? 'WHERE t.slug = $1' : '';
  const params = tenantSlug ? [tenantSlug] : [];
  const { rows } = await client.query(`
    SELECT mp.map_profile_id, mp.name, mp.layout, mp.updated_at, t.slug
    FROM map_profiles mp JOIN tenants t ON t.tenant_id = mp.tenant_id
    ${filter}
    ORDER BY mp.name`, params);
  return rows.map((r) => ({
    id: r.map_profile_id, tenantId: r.slug, name: r.name, layout: r.layout,
    updatedAt: new Date(r.updated_at).toISOString(),
  }));
}

// Global settings (migrations 032, 033). driverDelayUs is the driver module's
// turn-off delay used by the PWM duty correction; minOffUs is the shortest
// off-time at which the load still switches fully off, which caps the level.
// The dashboard needs both to show each frequency's range, the command path to
// correct and clamp.
export async function readSettings(client) {
  const { rows } = await client.query(
    "SELECT key, value #>> '{}' AS v FROM settings WHERE key IN ('driver_delay_us', 'min_off_us')");
  const num = (k) => {
    const r = rows.find((x) => x.key === k);
    const n = r ? Number(r.v) : NaN;
    return Number.isFinite(n) ? n : null;
  };
  // Missing or invalid → null; the command builder then refuses PWM.
  return { driverDelayUs: num('driver_delay_us'), minOffUs: num('min_off_us') };
}
// ═══ MIRROR END config-reads ═══

// ═══ MIRROR BEGIN config-writes-1 ═══ byte-identical copy in SENSEable-API src/config.js;
// scripts/drift-check.mjs fails if the two differ. Edit both or neither.
// ── Notifications ───────────────────────────────────────────────────────────

export const markAllNotificationsRead = async (client) => {
  await client.query('UPDATE notifications SET is_read = true WHERE NOT is_read');
  return { ok: true, unread: 0 };
};

export const markNotificationRead = async (client, { id }) => {
  const { rowCount } = await client.query(
    'UPDATE notifications SET is_read = true WHERE notification_id = $1', [id]);
  if (!rowCount) throw bad(404, 'not found');
  return { ok: true };
};

// Several notifications at once: { ids: [...], action: 'read' | 'delete' }.
// Delete marks the row (deleted_at) rather than removing it, so the sync worker
// can carry the deletion to the other tier; reads skip marked rows.
export const updateNotifications = async (client, { body }) => {
  const { ids, action } = body ?? {};
  if (!Array.isArray(ids) || !ids.length || ids.length > 5000
      || !ids.every((i) => Number.isSafeInteger(Number(i)) && Number(i) > 0)) {
    throw bad(400, 'ids must be a list of notification ids');
  }
  const sql = action === 'read'
    ? 'UPDATE notifications SET is_read = true WHERE notification_id = ANY($1::bigint[]) AND NOT is_read'
    : action === 'delete'
      ? 'UPDATE notifications SET deleted_at = now(), is_read = true WHERE notification_id = ANY($1::bigint[]) AND deleted_at IS NULL'
      : null;
  if (!sql) throw bad(400, "action must be 'read' or 'delete'");
  const { rowCount } = await client.query(sql, [ids.map(Number)]);
  return { ok: true, changed: rowCount };
};

// ── Calibration formulas ────────────────────────────────────────────────────

// How the formula was obtained (API migration 021). Only known fields are kept,
// numbers are checked, and the time is the server's, so the record can be
// trusted as an audit trail. null = typed in by hand / older client.
const CAL_METHODS = new Set(['unguided', '1-point', '2-point', 'preset', 'custom']);
function cleanCalibration(c) {
  if (c == null) return null;
  if (typeof c !== 'object' || !CAL_METHODS.has(c.method)) throw bad(400, 'calibration.method is invalid');
  const num = (v) => (v == null || v === '' ? null : Number(v));
  const points = (Array.isArray(c.points) ? c.points : []).slice(0, 100).map((p) => ({
    unit: num(p?.unit), raw_adc: num(p?.raw_adc), millivolts: num(p?.millivolts),
  }));
  if (points.some((p) => [p.unit, p.raw_adc, p.millivolts].some((v) => v !== null && !Number.isFinite(v)))) {
    throw bad(400, 'calibration points must be numbers');
  }
  const r2 = num(c.r2);
  return {
    method: c.method,
    rig_id: typeof c.rig_id === 'string' && c.rig_id ? c.rig_id.slice(0, 64) : null,
    points,
    r2: Number.isFinite(r2) ? r2 : null,
    calibrated_at: new Date().toISOString(),
  };
}

export const createFormula = async (client, { tenantSlug, body }) => {
  const { label, formula } = body ?? {};
  if (!label || !formula) throw bad(400, 'label and formula required');
  const calibration = cleanCalibration(body?.calibration);

  const { rows } = await client.query(
    `SELECT tenant_id FROM tenants WHERE slug = $1`, [tenantSlug]);
  const tenantId = rows[0]?.tenant_id;
  if (!tenantId) throw bad(404, `unknown tenant '${tenantSlug}'`);

  // ON CONFLICT rather than a plain insert: the edge may already have created
  // this exact formula during an outage and replicated it up. Same label in the
  // same tenant is the same formula, and derive_pk() gives both the same id.
  const { rows: out } = await client.query(
    `INSERT INTO calibration_formulas (tenant_id, label, expression, calibration)
     VALUES ($1, $2, $3, $4::jsonb)
     ON CONFLICT (tenant_id, label) DO UPDATE
       SET expression = EXCLUDED.expression, calibration = EXCLUDED.calibration
     RETURNING formula_id, label, expression, calibration`,
    [tenantId, label, formula, calibration ? JSON.stringify(calibration) : null]);

  return { id: out[0].formula_id, tenantId: tenantSlug,
           label: out[0].label, formula: out[0].expression, calibration: out[0].calibration };
};

// ports.formula_id is ON DELETE SET NULL, so the database clears the formula
// from every channel it was assigned to. No second statement needed, and no way
// for a channel to end up pointing at a formula that no longer exists.
export const deleteFormula = async (client, { id }) => {
  const { rowCount } = await client.query(
    'DELETE FROM calibration_formulas WHERE formula_id = $1', [id]);
  return { ok: true, removed: rowCount };
};

// ── Calibration formula of one port ──────────────────────────────────────────
// The port is addressed through its device (deviceId = "slug:nodeId"), like the
// edge's PUT /devices/:d/modules/:m/ports/:p/formula. A board address alone is
// not unique — every ADS1115 defaults to 0x48 — and the old address-only route
// assigned the formula to whichever node the database returned first.
export const assignPortFormula = async (client, { deviceId, moduleId, portId, body }) => {
  const label = body?.formulaLabel ?? null;

  const { rows: portRows } = await client.query(
    `SELECT p.port_id FROM ports p
       JOIN modules m ON m.module_id = p.module_id
       JOIN devices d ON d.device_id = m.device_id
      WHERE d.node_id = $1 AND lower(m.i2c_address) = lower($2) AND p.port_code = $3`,
    [nodeIdOf(deviceId), moduleId, portId]);
  if (!portRows.length) throw bad(404, `unknown channel ${moduleId}/${portId} on ${deviceId}`);

  let formulaId = null;
  if (label) {
    // RLS confines this to the caller's tenant, so a same-named formula in
    // another organization can never be picked.
    const { rows } = await client.query(
      'SELECT formula_id FROM calibration_formulas WHERE label = $1', [label]);
    if (!rows.length) throw bad(404, `unknown formula '${label}'`);
    formulaId = rows[0].formula_id;
  }

  // cal_type flips with the assignment: 'expr' evaluates the formula, 'linear'
  // falls back to the stored slope/offset. Leaving it stale would keep the
  // ingest pipeline on the old conversion after the operator changed it.
  await client.query(
    `UPDATE ports SET formula_id = $2, cal_type = $3 WHERE port_id = $1`,
    [portRows[0].port_id, formulaId, formulaId ? 'expr' : 'linear']);

  return { ok: true, formulaLabel: formulaId ? label : null };
};

// ── Interactive map ─────────────────────────────────────────────────────────

export const saveMapSensors = async (client, { body }) => {
  if (!Array.isArray(body)) throw bad(400, 'expected an array');

  // Replace-then-insert inside ONE transaction (withTenantScope wraps it), so a
  // failure halfway cannot leave the map empty. RLS confines the DELETE to the
  // caller's tenant, which is why it needs no explicit tenant predicate.
  await client.query('DELETE FROM map_sensors');

  for (const s of body) {
    const { rows } = await client.query(
      `SELECT p.port_id, p.tenant_id
         FROM ports p
         JOIN modules m ON m.module_id = p.module_id
         JOIN devices d ON d.device_id = m.device_id
        WHERE d.node_id = $1 AND lower(m.i2c_address) = lower($2) AND p.port_code = $3`,
      [nodeIdOf(s.deviceId), s.moduleId, s.portId]);
    if (!rows.length) continue;              // stale reference to removed hardware
    await client.query(
      `INSERT INTO map_sensors (tenant_id, port_id, x, y) VALUES ($1,$2,$3,$4)
       ON CONFLICT (tenant_id, port_id) DO UPDATE SET x = EXCLUDED.x, y = EXCLUDED.y`,
      [rows[0].tenant_id, rows[0].port_id, s.x, s.y]);
  }

  const { rows } = await client.query(
    `SELECT d.node_id, m.i2c_address, p.port_code, ms.x, ms.y
       FROM map_sensors ms
       JOIN ports p   ON p.port_id = ms.port_id
       JOIN modules m ON m.module_id = p.module_id
       JOIN devices d ON d.device_id = m.device_id
       JOIN tenants t ON t.tenant_id = ms.tenant_id
      ORDER BY d.node_id, m.i2c_address, p.port_index`);
  return rows.map((r, i) => ({
    id: `map-${i}`, deviceId: r.node_id, moduleId: r.i2c_address,
    portId: r.port_code, x: r.x, y: r.y,
  }));
};

// Saved map layouts. One per (organization, name): saving under an existing
// name replaces it, which is what "Save as Profile" with the same name means.
const MAP_PROFILE_MAX_BYTES = 1_000_000;
export const saveMapProfile = async (client, { tenantSlug, body }) => {
  const name = String(body?.name ?? '').trim().slice(0, 120);
  const layout = body?.layout;
  if (!name) throw bad(400, 'profile name required');
  if (!layout || typeof layout !== 'object' || Array.isArray(layout)
      || (layout.sensors != null && !Array.isArray(layout.sensors))
      || (layout.shapes != null && !Array.isArray(layout.shapes))) {
    throw bad(400, 'layout must be an object with sensors/shapes arrays');
  }
  const json = JSON.stringify(layout);
  if (json.length > MAP_PROFILE_MAX_BYTES) throw bad(413, 'map layout is too large to save');
  const { rows } = await client.query(
    `INSERT INTO map_profiles (tenant_id, name, layout)
     VALUES ((SELECT tenant_id FROM tenants WHERE slug = $1), $2, $3::jsonb)
     ON CONFLICT (tenant_id, name) DO UPDATE SET layout = EXCLUDED.layout
     RETURNING map_profile_id, name, layout, updated_at`,
    [tenantSlug, name, json]);
  return { id: rows[0].map_profile_id, tenantId: tenantSlug, name: rows[0].name,
           layout: rows[0].layout, updatedAt: new Date(rows[0].updated_at).toISOString() };
};

export const deleteMapProfile = async (client, { id }) => {
  const { rowCount } = await client.query(
    'DELETE FROM map_profiles WHERE map_profile_id::text = $1', [String(id)]);
  if (!rowCount) throw bad(404, 'map profile not found');
  return { ok: true };
};
// ═══ MIRROR END config-writes-1 ═══

// ═══ MIRROR BEGIN config-writes-2 ═══ byte-identical copy in SENSEable-API src/config.js;
// scripts/drift-check.mjs fails if the two differ. Edit both or neither.
// ── Sensor metadata (Edit Sensor) ───────────────────────────────────────────
// Label, unit, range and safe band of one port. The same rules as the Edit
// Sensor form, checked again here: the browser is not a trust boundary.
function sensorConfig(body) {
  const label = String(body?.label ?? '').trim();
  const unit = String(body?.unit ?? '').trim();
  const [rangeMin, rangeMax, safeMin, safeMax] =
    ['rangeMin', 'rangeMax', 'safeMin', 'safeMax'].map((k) => Number(body?.[k]));
  if (!label || !unit) throw bad(400, 'label and unit are required');
  if (![rangeMin, rangeMax, safeMin, safeMax].every(Number.isFinite)) throw bad(400, 'range and safe values must be numbers');
  if (rangeMin >= rangeMax) throw bad(400, 'range min must be less than range max');
  if (safeMin > safeMax || safeMin < rangeMin || safeMax > rangeMax) {
    throw bad(400, 'safe range must fall within the overall range');
  }
  return { label, unit, rangeMin, rangeMax, safeMin, safeMax };
}

export const updatePortConfig = async (client, { deviceId, moduleId, portId, body }) => {
  const c = sensorConfig(body);
  const { rowCount } = await client.query(
    `UPDATE ports p SET label = $4, unit = $5, range_min = $6, range_max = $7,
                        safe_min = $8, safe_max = $9, configured = true
       FROM modules m, devices d
      WHERE m.module_id = p.module_id AND d.device_id = m.device_id
        AND d.node_id = $1 AND lower(m.i2c_address) = lower($2) AND p.port_code = $3`,
    [nodeIdOf(deviceId), moduleId, portId, c.label, c.unit, c.rangeMin, c.rangeMax, c.safeMin, c.safeMax]);
  if (!rowCount) throw bad(404, 'channel not found');
  return { ok: true, ...c };
};

// ── Sensor profiles (named presets for Edit Sensor) ─────────────────────────
// One per (organization, name): saving under an existing name replaces it.
export const createSensorProfile = async (client, { tenantSlug, body }) => {
  const name = String(body?.name ?? '').trim();
  if (!name) throw bad(400, 'profile name required');
  const c = sensorConfig(body);
  const { rows } = await client.query(
    `INSERT INTO sensor_profiles (tenant_id, name, label, unit, range_min, range_max, safe_min, safe_max)
     VALUES ((SELECT tenant_id FROM tenants WHERE slug = $1), $2, $3, $4, $5, $6, $7, $8)
     ON CONFLICT (tenant_id, name) DO UPDATE SET
       label = EXCLUDED.label, unit = EXCLUDED.unit, range_min = EXCLUDED.range_min,
       range_max = EXCLUDED.range_max, safe_min = EXCLUDED.safe_min, safe_max = EXCLUDED.safe_max
     RETURNING profile_id`,
    [tenantSlug, name, c.label, c.unit, c.rangeMin, c.rangeMax, c.safeMin, c.safeMax]);
  return { id: rows[0].profile_id, tenantId: tenantSlug, name, ...c };
};

export const deleteSensorProfile = async (client, { id }) => {
  const { rowCount } = await client.query(
    'DELETE FROM sensor_profiles WHERE profile_id::text = $1', [String(id)]);
  if (!rowCount) throw bad(404, 'profile not found');
  return { ok: true };
};
// ═══ MIRROR END config-writes-2 ═══
