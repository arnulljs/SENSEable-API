// routes.js ─────────────────────────────────────────────────────────────────
// HTTP surface. Existing read/mutation endpoints are unchanged; new endpoints
// added for the frozen command/ack lifecycle:
//
//   POST /commands          issue a downward command (actuate | bus_recovery |
//                           sensor_port_up | sensor_port_down). The backend
//                           resolves the broker `tid` from tenants.mqtt_tid,
//                           builds the wire envelope, logs it (cid), and
//                           publishes to usc/thesis/{tid}/{nid}/cmd if a broker
//                           is connected.
//   GET  /commands          recent command log with latest ack status.
//   POST /ingest/ack        broker-free ack injection (parallels telemetry).
//   GET/POST/DELETE /node-assignments
//                           NODE-TENANT-OVERRIDE: bench-only node -> tenant pin.

import { Router } from 'express';
import crypto from 'node:crypto';
import { adminPool, withTenant } from '../db/pool.js';
import { readActuations } from './actuations.js';
import {
  store, projectDevices, refreshConfig,
  findNode, recordCommand, applyActuatorCommand,
  renameDevice, renameModule, renameActuator,
  removeDevice, removeModule, removePort, setPortEnabled,
  listNodeAssignments, assignNodeToTenant, clearNodeAssignment, commandTidFor,
} from './store.js';
import { ingestTelemetry, ingestDiscovery, ingestAck, refreshAll } from './ingest.js';
import { fitLinear } from './calibration.js';
import * as cfg from './config.js';
import { buildCommand, cmdTopic, CHIP_ADDRS, pwmLevel } from './commands.js';
import { publishCommand, getMqttStats } from './mqtt.js';
import { markPublished, getDispatchStats } from './dispatch.js';
import { broadcastDevices, getRealtimeStats } from './realtime.js';
import { writeLimiter, commandLimiter, logSecurityEvent, getSecurityEvents } from './security.js';
import { getPresenceStats } from './presence.js';
import { getReconcileStats } from './reconcile.js';
import { noteDashboardActivity, getClaimStats } from './claim.js';
import { TIER, describeRole } from './role.js';

export const router = Router();

function tenantOf(req) {
  return req.get('x-tenant-id') || req.query.tenant || null;
}

// A header the dashboard URI-encodes (names may be non-ASCII, which fetch()
// refuses to put in a header as-is). Malformed encoding → taken literally.
function headerText(req, name) {
  const v = req.get(name);
  if (!v) return null;
  try { return decodeURIComponent(v); } catch { return v; }
}

const wrap = (fn) => (req, res) =>
  Promise.resolve(fn(req, res)).catch((e) => {
    console.error('[routes]', e);
    res.status(500).json({ error: e.message });
  });

router.use((req, res, next) => {
  if (!store.ready) return res.status(503).json({ error: 'store hydrating, retry shortly' });
  next();
});

// Writes get a tighter budget than reads: no operator renames a board sixty
// times a minute, and this is the surface where a runaway loop does real damage.
router.use((req, res, next) => {
  if (req.method === 'GET' || req.method === 'OPTIONS') return next();
  return writeLimiter(req, res, next);
});

// Downlink commands are tighter still — each one actuates physical hardware.
router.use('/commands', (req, res, next) => {
  if (req.method !== 'POST') return next();
  return commandLimiter(req, res, next);
});

// --- Read models the frontend renders ---------------------------------------
// Same contract as the cloud tier (SENSEable/api/_db.js withTenantScope): no
// organization → 400, unknown → 404, then the work runs inside withTenant(), so
// row-level security confines it to that organization. Configuration handlers
// are the cloud's own functions (src/config.js, mirrored byte for byte).
function scopedTenant(req, res) {
  const slug = tenantOf(req);
  if (!slug) {
    logSecurityEvent('missing_tenant', req, `${req.method} ${req.path}`);
    res.status(400).json({ error: 'tenant is required — pass x-tenant-id' });
    return null;
  }
  const t = store.tenants[slug];
  if (!t) { res.status(404).json({ error: `unknown tenant '${slug}'` }); return null; }
  return t;
}

// `after` runs once the transaction has committed: refresh this process's
// cached port settings (ingest converts and alerts from them) and tell other
// open dashboards something changed.
const refreshPorts = async () => { await refreshConfig(); broadcastDevices(); };

function scoped(fn, { after } = {}) {
  return wrap(async (req, res) => {
    const t = scopedTenant(req, res);
    if (!t) return;
    try {
      const data = await withTenant(t.id, (c) => fn(c, {
        ...req.query, ...req.params, tenantSlug: t.slug, body: req.body ?? {}, req,
      }));
      if (after) await after();
      res.status(req.method === 'POST' ? 201 : 200).json(data);
    } catch (e) {
      if (e.status) return res.status(e.status).json({ error: e.message });
      throw e;
    }
  });
}

router.get('/devices', (req, res) => {
  const t = scopedTenant(req, res);
  if (!t) return;
  noteDashboardActivity(t.slug);   // claim.js: which org is logged in
  refreshAll();
  res.json(projectDevices(t.slug));
});

router.get('/notifications', scoped(cfg.readNotifications));
router.post('/notifications/read-all', scoped(cfg.markAllNotificationsRead));
router.post('/notifications/:id/read', scoped(cfg.markNotificationRead));
router.post('/notifications/bulk', scoped(cfg.updateNotifications));

router.get('/formulas', scoped(cfg.readFormulas));
router.post('/formulas/fit', (req, res) => {
  const fit = fitLinear(req.body?.points ?? []);
  if (!fit) return res.status(400).json({ error: 'need >= 2 valid {raw,value} points' });
  res.json(fit);
});
// Saving under an existing label replaces its expression, so ports using it
// must pick up the new one.
router.post('/formulas', scoped(cfg.createFormula, { after: refreshPorts }));
// Deleting a formula clears it from every channel (ON DELETE SET NULL), so the
// cached port calibrations must be re-read.
router.delete('/formulas/:id', scoped(cfg.deleteFormula, { after: refreshPorts }));

router.get('/sensor-profiles', scoped(cfg.readSensorProfiles));
router.post('/sensor-profiles', scoped(cfg.createSensorProfile));
router.delete('/sensor-profiles/:id', scoped(cfg.deleteSensorProfile));

router.get('/map-sensors', scoped(cfg.readMapSensors));
router.put('/map-sensors', scoped(cfg.saveMapSensors));
router.get('/map-profiles', scoped(cfg.readMapProfiles));
router.get('/settings', scoped(cfg.readSettings));
router.put('/map-profiles', scoped(cfg.saveMapProfile));
router.delete('/map-profiles/:id', scoped(cfg.deleteMapProfile));

// One port's calibration formula ({ formulaLabel | null }) and its Edit Sensor
// metadata (label, unit, range, safe band). Addressed through the device: a
// board address alone is shared by every node with an ADS1115 at 0x48.
router.put('/devices/:deviceId/modules/:moduleId/ports/:portId/formula',
  scoped(cfg.assignPortFormula, { after: refreshPorts }));
router.patch('/devices/:deviceId/modules/:moduleId/ports/:portId',
  scoped(cfg.updatePortConfig, { after: refreshPorts }));

// --- Renames (device / module / actuator) -----------------------------------
// PATCH { name }. Persists to Postgres (RLS-enforced) and updates the cache, so
// the new name shows everywhere the entity is referenced on the next poll.
// The updated device projection is returned so the client can reconcile.
// Every mutating route that returns an updated device funnels through here, so
// this is also the one place that needs to tell OTHER open dashboards the read
// model moved. Without it a rename or a channel disable would reach the editor
// immediately (it's in the response) but not the operator watching the same
// tenant on another screen until their next reload.
function projectOne(dev) {
  broadcastDevices();
  return projectDevices(dev.tenantId).find((d) => d.id === dev.id) ?? null;
}

// A device is addressed as `${slug}:${nodeId}` and must belong to the declared
// organization, as on the cloud tier, where RLS hides every other org's rows.
function resolveDevice(req, res, deviceId = req.params.deviceId) {
  const t = scopedTenant(req, res);
  if (!t) return null;
  const dev = findNode(deviceId);
  if (!dev || dev.tenantId !== t.slug) {
    res.status(404).json({ error: `unknown device '${deviceId}'` });
    return null;
  }
  return dev;
}

router.patch('/devices/:deviceId', wrap(async (req, res) => {
  const dev = resolveDevice(req, res);
  if (!dev) return;
  try {
    await renameDevice(dev, req.body?.name);
  } catch (e) {
    return res.status(400).json({ error: e.message });
  }
  res.json({ ok: true, device: projectOne(dev) });
}));

router.patch('/devices/:deviceId/modules/:moduleId', wrap(async (req, res) => {
  const dev = resolveDevice(req, res);
  if (!dev) return;
  try {
    await renameModule(dev, req.params.moduleId, req.body?.name);
  } catch (e) {
    const code = /unknown module/.test(e.message) ? 404 : 400;
    return res.status(code).json({ error: e.message });
  }
  res.json({ ok: true, device: projectOne(dev) });
}));

router.patch('/devices/:deviceId/actuators/:actuatorId', wrap(async (req, res) => {
  const dev = resolveDevice(req, res);
  if (!dev) return;
  try {
    await renameActuator(dev, req.params.actuatorId, req.body?.name);
  } catch (e) {
    const code = /unknown actuator/.test(e.message) ? 404 : 400;
    return res.status(code).json({ error: e.message });
  }
  res.json({ ok: true, device: projectOne(dev) });
}));

// --- Channel enable / disable ------------------------------------------------
// PATCH { enabled: bool, reason?: string }
//
// Silences an ADC channel with nothing wired to it. A floating ADS1115 input
// reads leakage voltage — typically a few thousand counts — which the pipeline
// would otherwise render as a healthy gauge for a socket with no sensor in it.
//
// This does TWO things, because either alone is insufficient:
//
//   1. Sends sensor_port_down/up to the node, so the firmware stops sampling the
//      channel at source. This is the real fix — the garbage never enters the
//      pipeline. It is best-effort: the current firmware may not implement the
//      command branch yet, and no broker may be attached.
//
//   2. Sets ports.enabled, which takes effect immediately and unconditionally.
//      The dashboard is correct from the next poll whether or not (1) landed.
router.patch('/devices/:deviceId/modules/:moduleId/ports/:portId/enabled',
  wrap(async (req, res) => {
    const dev = resolveDevice(req, res);
    if (!dev) return;

    const enabled = req.body?.enabled;
    if (typeof enabled !== 'boolean') {
      return res.status(400).json({ error: 'body must be { enabled: true | false }' });
    }

    let port;
    try {
      port = await setPortEnabled(dev, req.params.moduleId, req.params.portId,
                                  enabled, req.body?.reason ?? null);
    } catch (e) {
      return res.status(e.status ?? 400).json({ error: e.message });
    }

    // Best-effort firmware command. Chip index is the position of the board's
    // I2C address in the fixed 0x48..0x4B range the protocol defines.
    let command = null;
    try {
      // NODE-TENANT-OVERRIDE: the node's real tid, not necessarily its tenant's.
      const mqttTid = commandTidFor(dev);
      const chip = CHIP_ADDRS.indexOf(String(req.params.moduleId).toLowerCase());
      if (mqttTid && chip >= 0 && Number.isInteger(port.channel)) {
        const envelope = buildCommand(
          enabled ? 'sensor_port_up' : 'sensor_port_down',
          { tid: mqttTid, nid: dev.nodeId },
          { chip, ch: port.channel });
        const rec = await recordCommand(dev, envelope);
        const published = publishCommand(cmdTopic(mqttTid, dev.nodeId), envelope);
        // Stamp it so the outbox dispatcher does not send it a second time.
        // Leaving it unstamped is harmless but wasteful: the node would receive
        // the same envelope twice, once now and once on the next sweep.
        if (published) markPublished(envelope.cid);
        command = { cid: envelope.cid, published, action: envelope.action, id: rec?.id ?? null };
      }
    } catch (e) {
      // A firmware that can't be told is not a failure: the server-side flag
      // already made the dashboard correct.
      console.warn('[routes] sensor_port toggle not sent:', e.message);
    }

    res.json({ ok: true, enabled: port.enabled, command, device: projectOne(dev) });
  }));

// --- Removal (operator-initiated) -------------------------------------------
// Hardware that goes quiet is KEPT and marked Offline — never auto-deleted —
// so a dropped connection can't destroy an operator's calibration work. These
// endpoints are the only way inventory is removed, and they refuse (409) while
// the target is still reporting. Deletes cascade: removing a board removes its
// channels, removing a node removes everything under it.
router.delete('/devices/:deviceId', wrap(async (req, res) => {
  const dev = resolveDevice(req, res);
  if (!dev) return;
  try {
    const r = await removeDevice(dev);
    res.json({ ok: true, ...r });
  } catch (e) {
    res.status(e.status ?? 400).json({ error: e.message });
  }
}));

router.delete('/devices/:deviceId/modules/:moduleId', wrap(async (req, res) => {
  const dev = resolveDevice(req, res);
  if (!dev) return;
  try {
    const r = await removeModule(dev, req.params.moduleId);
    res.json({ ok: true, ...r, device: projectOne(dev) });
  } catch (e) {
    res.status(e.status ?? 400).json({ error: e.message });
  }
}));

router.delete('/devices/:deviceId/modules/:moduleId/ports/:portId', wrap(async (req, res) => {
  const dev = resolveDevice(req, res);
  if (!dev) return;
  try {
    const r = await removePort(dev, req.params.moduleId, req.params.portId);
    res.json({ ok: true, ...r, device: projectOne(dev) });
  } catch (e) {
    res.status(e.status ?? 400).json({ error: e.message });
  }
}));

// The command fields a request may set (same list as SENSEable/api/_write.js).
const COMMAND_FIELDS = ['port', 'mode', 'state', 'duty', 'level', 'dur', 'freq', 'busId', 'chip', 'ch', 'ms'];

// --- Commands (downward) ----------------------------------------------------
// Body: { deviceId, action, ...branchParams }
//   actuate            { port|actuatorId, mode:'bin'|'pwm', state?, level?, freq?, dur? }
//                      (PWM takes level = percent at the load; see commands.js)
//   bus_recovery       { busId }
//   sensor_port_up     { chip, ch }
//   sensor_port_down   { chip, ch }
router.post('/commands', wrap(async (req, res) => {
  const { deviceId, action } = req.body ?? {};
  if (!deviceId || !action) {
    return res.status(400).json({ error: 'deviceId and action are required' });
  }

  const dev = resolveDevice(req, res, deviceId);
  if (!dev) return;

  // Resolve the BROKER tenant string (tenant-123). The browser never supplies
  // this — it only knows the slug. NODE-TENANT-OVERRIDE: commandTidFor()
  // prefers the tid the node itself publishes with, so a node pinned to a
  // different tenant still receives its commands.
  const tid = commandTidFor(dev);
  if (!tid) {
    return res.status(409).json({
      error: `tenant '${dev.tenantId}' has no mqtt_tid mapping — set tenants.mqtt_tid`,
    });
  }

  // Branch fields only, the same allowlist as the cloud (api/_write.js): tid,
  // nid and the driver delay always come from this server, never the request.
  const params = Object.fromEntries(COMMAND_FIELDS.filter((k) => req.body[k] != null).map((k) => [k, req.body[k]]));
  if (action === 'actuate' && params.port == null && req.body.actuatorId != null) {
    const act = (dev.actuators ?? []).find((a) => a.id === req.body.actuatorId);
    if (!act) return res.status(404).json({ error: `unknown actuator '${req.body.actuatorId}'` });
    params.port = act.port; // 'OUT1' → builder parses to int
  }
  // PWM duty correction and cap: a PWM actuate is built from the operator's
  // level, the driver delay and the minimum off-time in the settings table
  // (synced from the cloud).
  const pwm = action === 'actuate' && String(params.mode ?? '').toLowerCase() === 'pwm';
  const settings = pwm ? await cfg.readSettings(adminPool) : null;
  if (pwm) Object.assign(params, settings);

  let envelope;
  try {
    envelope = buildCommand(action, { tid, nid: dev.nodeId }, params);
  } catch (e) {
    return res.status(400).json({ error: e.message });
  }

  // Log the command (cid) so the ack can correlate back to it, with who sent
  // it for the actuation history. The edge has no per-user sign-in (it trusts
  // x-tenant-id on the LAN), so the name is what the dashboard reports and is
  // marked via 'edge'; the cloud tier takes it from the verified session.
  // The level actually sent: the operator's, clamped to the usable range.
  const levelPct = pwm ? pwmLevel(Number(params.level), envelope.freq, settings.driverDelayUs, settings.minOffUs) : null;
  const record = await recordCommand(dev, envelope, {
    name: headerText(req, 'x-user-name'),
    role: headerText(req, 'x-user-role'),
    via: 'edge',
  }, levelPct);

  // Optimistically reflect an actuate on its actuator (last_ack='pending').
  if (action === 'actuate') {
    applyActuatorCommand(dev, envelope.port, {
      mode: envelope.mode,
      state: envelope.mode === 'bin' ? envelope.state : (envelope.duty > 0 && envelope.state !== 0 ? 1 : 0),
      duty: envelope.duty,
      freq: envelope.freq,      // same as the cloud's optimistic UPDATE (api/_write.js)
      levelPct,
      dur: envelope.dur,
    });
    // Cross-operator actuation lockout: push the 'pending' state to every other
    // open dashboard NOW, before the ack returns, so their Start button greys
    // out the moment this output goes in-flight. The ack path already
    // broadcasts (mqtt route / POST /ingest/ack), which releases the lock when
    // a terminal status lands; this is the matching edge for the issue side.
    broadcastDevices();
  }

  const topic = cmdTopic(tid, dev.nodeId);
  const published = publishCommand(topic, envelope);
  if (published) markPublished(envelope.cid);

  res.status(201).json({
    ok: true,
    cid: envelope.cid,
    topic,
    published,               // false ⇒ no broker connected; envelope logged only
    envelope,
    levelPct,
    command: record,
  });
}));

// --- Readings export (mirror of SENSEable/api/_read.js readReadings) --------
// The edge reads its own database: the same rows, synced from the cloud.
// Readings of ONE port over a time range, oldest first, for "Export data".
// ?device=slug:NODE-…&module=0x48&port=A0&since=<ISO>&until=<ISO> (until
// defaults to now). Capped at READINGS_EXPORT_CAP rows; `truncated` says so.
const EXPORT_CAP = Number(process.env.READINGS_EXPORT_CAP ?? 50_000);
async function readReadings(client, { tenantSlug = null, device, module, port, since, until, limit, offset } = {}) {
  // Two modes. With `limit`: ONE PAGE, newest first, plus the total, for the
  // sensor page's paged history table (since optional). Without: the export,
  // oldest first, capped at EXPORT_CAP.
  const paged = limit != null && limit !== '';
  const nodeId = String(device ?? '').split(':').slice(1).join(':');
  const from = since ? new Date(since) : paged ? new Date(0) : new Date(NaN);
  const to = until ? new Date(until) : new Date();
  if (!nodeId || !module || !port || Number.isNaN(from.getTime()) || Number.isNaN(to.getTime())) {
    const e = new Error('device, module, port and since (ISO time) are required'); e.status = 400; throw e;
  }
  const lim = paged ? Number(limit) : EXPORT_CAP + 1;
  const off = paged ? Number(offset ?? 0) : 0;
  if (paged && (!Number.isInteger(lim) || lim < 1 || lim > 500 || !Number.isInteger(off) || off < 0)) {
    const e = new Error('limit must be 1..500 and offset a whole number >= 0'); e.status = 400; throw e;
  }
  const params = [nodeId, module, port, from.toISOString(), to.toISOString()];
  let scope = '';
  if (tenantSlug) { params.push(tenantSlug); scope = `AND t.slug = $${params.length}`; }
  const where = `
      FROM readings r
      JOIN ports p   ON p.port_id = r.port_id
      JOIN modules m ON m.module_id = p.module_id
      JOIN devices d ON d.device_id = m.device_id
      JOIN tenants t ON t.tenant_id = d.tenant_id
     WHERE d.node_id = $1 AND m.i2c_address = $2 AND p.port_code = $3
       AND r.ts >= $4 AND r.ts <= $5 ${scope}`;
  const { rows } = await client.query(`
    SELECT r.ts, r.value, r.raw_adc, r.status, r.code, r.n, r.win_ms,
           r.value_min, r.value_max, r.raw_min, r.raw_max, r.origin, r.received_at
    ${where}
     ORDER BY r.ts ${paged ? 'DESC' : 'ASC'}
     LIMIT $${params.length + 1} OFFSET $${params.length + 2}`, [...params, lim, off]);
  const total = paged
    ? Number((await client.query(`SELECT count(*) AS n ${where}`, params)).rows[0].n)
    : null;
  const truncated = !paged && rows.length > EXPORT_CAP;
  const shown = paged ? rows : rows.slice(0, EXPORT_CAP);
  return {
    device, module, port, from: from.toISOString(), to: to.toISOString(),
    ...(paged ? { total, offset: off, limit: lim } : {}),
    count: shown.length, truncated,
    readings: shown.map((r) => ({
      timestamp: new Date(r.ts).toISOString(),
      value: r.value == null ? null : Number(r.value), raw: r.raw_adc == null ? null : Number(r.raw_adc),
      status: r.status, code: r.code, n: r.n, winMs: r.win_ms,
      min: r.value_min == null ? null : Number(r.value_min), max: r.value_max == null ? null : Number(r.value_max),
      rawMin: r.raw_min, rawMax: r.raw_max, source: r.origin,
      receivedAt: r.received_at ? new Date(r.received_at).toISOString() : null,
    })),
  };
}

router.get('/readings', wrap(async (req, res) => {
  const t = scopedTenant(req, res);
  if (!t) return;
  try {
    res.json(await readReadings(adminPool, { ...req.query, tenantSlug: t.slug }));
  } catch (e) {
    if (e.status) return res.status(e.status).json({ error: e.message });
    throw e;
  }
}));

// --- Actuation history (mirror of SENSEable/api/_read.js readActuations) -----
// Tenant-scoped through RLS (withTenant), like the cloud tier: the database
// function does the work and the policy decides what this org may see.
router.get('/actuations', wrap(async (req, res) => {
  const t = store.tenants[tenantOf(req) ?? ''];
  if (!t) return res.status(400).json({ error: 'x-tenant-id (organization) is required' });
  try {
    res.json(await withTenant(t.id, (c) => readActuations(c, req.query)));
  } catch (e) {
    if (e.status) return res.status(e.status).json({ error: e.message });
    throw e;
  }
}));

router.get('/commands', (req, res) => {
  const t = scopedTenant(req, res)?.slug;
  if (!t) return;
  const dev = req.query.device;
  let list = store.commands.filter((c) => c.tenantId === t);
  if (dev) list = list.filter((c) => c.deviceId === dev);
  res.json(list);
});

// --- Ingest (broker-free) ---------------------------------------------------
// These mirror the broker path for bench work and tests, so they push on
// success for the same reason route() in mqtt.js does.
router.post('/ingest/telemetry', wrap(async (req, res) => {
  const result = await ingestTelemetry(req.body);
  if (result.ok) broadcastDevices();
  res.status(result.ok ? 200 : 400).json(result);
}));

router.post('/ingest/discovery', wrap(async (req, res) => {
  const result = await ingestDiscovery(req.body);
  if (result.ok) broadcastDevices();
  res.status(result.ok ? 200 : 400).json(result);
}));

router.post('/ingest/ack', wrap(async (req, res) => {
  const result = await ingestAck(req.body);
  if (result.ok) broadcastDevices();
  res.status(result.ok ? 200 : 400).json(result);
}));

// --- NODE-TENANT-OVERRIDE: node tenant pins (bench testing only) -----------
// Cross-tenant by nature, so NOT scoped by x-tenant-id. Anyone who can reach
// this API can move any node into any tenant, which is fine for a single-team
// bench and is exactly why this is a testing tool, not a Designer feature.
router.get('/node-assignments', (_req, res) => res.json(listNodeAssignments()));

router.post('/node-assignments', wrap(async (req, res) => {
  const { nodeId, tenantSlug, note } = req.body ?? {};
  if (!nodeId || !tenantSlug) {
    return res.status(400).json({ error: 'nodeId and tenantSlug are required' });
  }
  try {
    res.json({ ok: true, ...(await assignNodeToTenant(nodeId, tenantSlug, note ?? null)) });
  } catch (e) {
    res.status(e.status ?? 400).json({ error: e.message });
  }
}));

router.delete('/node-assignments/:nodeId', wrap(async (req, res) => {
  res.json({ ok: true, ...(await clearNodeAssignment(req.params.nodeId)) });
}));

// --- Ops --------------------------------------------------------------------
// ── On-site sign-in (offline) ───────────────────────────────────────────────
// The dashboard signs in with Supabase Auth, which needs the internet. During an
// outage the copy of the app this server hosts (STATIC_DIR) is the only
// dashboard left, and nobody could sign in to it. This lets someone on the site
// network in with a password kept in THIS server's .env (LOCAL_LOGIN_PASSWORD).
//
// Edge only, by construction: the cloud API (Vercel) has no such route, and
// every cloud request needs a Supabase token, so a session made here is worth
// nothing there. Off unless LOCAL_LOGIN_PASSWORD is set. It grants no more than
// this server already allows: the edge API trusts x-tenant-id on the LAN.
const localLoginPassword = () => process.env.LOCAL_LOGIN_PASSWORD || '';
const sha = (s) => crypto.createHash('sha256').update(String(s)).digest();

router.get('/local-login', (_req, res) => {
  if (!localLoginPassword()) return res.json({ enabled: false, orgs: [] });
  const orgs = Object.values(store.tenants)
    .map((t) => ({ slug: t.slug, name: t.name ?? t.slug }))
    .sort((a, b) => a.name.localeCompare(b.name));
  res.json({ enabled: true, orgs });
});

router.post('/local-login', (req, res) => {
  const expected = localLoginPassword();
  if (!expected) return res.status(404).json({ error: 'on-site sign-in is not enabled on this server' });
  const { org, password } = req.body ?? {};
  // Hash both sides so the compare is constant-time whatever the lengths.
  if (!crypto.timingSafeEqual(sha(password ?? ''), sha(expected))) {
    logSecurityEvent('bad_local_login', req);
    return res.status(401).json({ error: 'Incorrect on-site password.' });
  }
  const t = store.tenants[String(org ?? '')];
  if (!t) return res.status(404).json({ error: `no organization '${org}' on this server` });
  res.json({ ok: true, slug: t.slug, name: t.name ?? t.slug, tenantId: t.id, role: 'designer' });
});

router.get('/health', (_req, res) => {
  // MQTT state is included because "the dashboard is frozen" has two very
  // different causes — the broker link is down, or the node stopped publishing —
  // and they are indistinguishable from the UI. `mqtt.lastPacketAgeMs` settles
  // it immediately, and `mqtt.refused` names any topic the broker's ACL denied.
  const mqtt = getMqttStats();
  const ws = getRealtimeStats();
  const security = getSecurityEvents();
  const presence = getPresenceStats();
  const reconcile = getReconcileStats();
  const dispatch = getDispatchStats();
  const freshest = store.devices.reduce(
    (acc, d) => (d.lastSeen && d.lastSeen > acc ? d.lastSeen : acc), 0);

  res.json({
    ok: true,
    store: store.ready ? 'postgres' : 'hydrating',
    nodes: store.devices.length,
    tenants: Object.keys(store.tenants).length,
    commands: store.commands.length,
    // Which tids ingest will accept. If the node's tid isn't here, every packet
    // is rejected and the dashboard freezes with no other clue.
    acceptedTids: Object.keys(store.tenantByMqttTid),
    // NODE-TENANT-OVERRIDE: nodes pinned to a tenant regardless of their tid.
    nodeOverrides: listNodeAssignments(),
    // Claim-on-connect state: whether it is on, and which organizations count
    // as logged in right now.
    claim: getClaimStats(),
    newestTelemetryAgeMs: freshest ? Date.now() - freshest : null,
    mqtt,
    // Socket subscriber count and broadcast counters: "the dashboard isn't
    // updating" is answerable from here without opening DevTools.
    ws,
    // Count only — the events themselves can name tenants and source
    // addresses, so they stay in the server log rather than an open endpoint.
    securityEvents: security.count,
    presence,
    // Drift between firmware channel state and operator intent, and how much
    // of it we corrected. Non-zero `drifted` with zero `corrected` means the
    // node isn't accepting sensor_port commands.
    reconcile,
    // Command outbox drain. Non-zero `expired` means commands authored in the
    // cloud aged out before any broker was reachable, which is the downlink's
    // version of a dropped packet.
    dispatch,
    // The tier answering this request. src/api.js uses it to label the
    // dashboard's connection chip without having to guess from the URL.
    tier: TIER,
    role: describeRole(),
    now: new Date().toISOString(),
  });
});
