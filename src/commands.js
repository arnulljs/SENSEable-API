// commands.js ───────────────────────────────────────────────────────────────
// Builds DOWNWARD command envelopes exactly as the frozen "cmd" schema defines
// them, and exactly as KorinneMargaret/SENSEable-HW's MQTTpublisher.py emits
// them. Pure + side-effect-free so it can be unit-tested and reused by both the
// HTTP route and the MQTT publisher.
//
// Common envelope (mandatory on every command):
//   { t:"cmd", v:1, tid, nid, cid, ts, action }
//
// Branches (discriminated by `action`):
//   bus_recovery        { bus_id:0|1 }
//   actuate             { port:1..8, mode:"bin"|"pwm", dur:>=0,
//                         state:0|1        (mode=bin),
//                         duty:0..255      (mode=pwm),
//                         freq:10..1000    (mode=pwm, optional, Hz) }
//   sensor_port_up|down { chip:0..3, ch:0..3 }
//   set_interval        { ms:5000..3600000 }
//
// IMPORTANT — tid is the BROKER tenant string ("tenant-123"), NOT our slug
// ("aquatech"). It must be resolved server-side from tenants.mqtt_tid; the
// browser is never trusted to stamp it. Callers pass the already-resolved tid.

import { randomUUID } from 'node:crypto';

export const SCHEMA_VERSION = 1;
export const TOPIC_BASE = process.env.MQTT_TOPIC_BASE ?? 'usc/thesis';

// Chip index (0..3) ↔ ADS1115 I2C address, per the schema.
export const CHIP_ADDRS = ['0x48', '0x49', '0x4a', '0x4b'];

export function newCid(prefix = 'cmd') {
  return `${prefix}-${randomUUID()}`;
}

// Downward command topic: usc/thesis/{tid}/{nid}/cmd
export function cmdTopic(tid, nid, base = TOPIC_BASE) {
  return `${base}/${tid}/${nid}/cmd`;
}

// Accept "OUT1".."OUT6", "out3", or a bare number; return the integer 1..6.
export function parsePortNumber(port) {
  if (typeof port === 'number') return port;
  const m = String(port).match(/(\d+)/);
  return m ? Number(m[1]) : NaN;
}

function reqInt(v, name) {
  const n = Number(v);
  if (!Number.isInteger(n)) throw new Error(`${name} must be an integer`);
  return n;
}

function base(action, { tid, nid, cid, ts }) {
  if (!tid) throw new Error('tid is required (resolve from tenants.mqtt_tid)');
  if (!nid) throw new Error('nid is required');
  return {
    t: 'cmd',
    v: SCHEMA_VERSION,
    tid,
    nid,
    cid: cid ?? newCid(action),
    ts: ts ?? Math.floor(Date.now() / 1000),
    action,
  };
}

// Branch A — bit-bang I2C recovery.
export function buildBusRecovery({ tid, nid, busId = 0, cid, ts }) {
  const b = reqInt(busId, 'bus_id');
  if (b !== 0 && b !== 1) throw new Error('bus_id must be 0 or 1');
  return { ...base('bus_recovery', { tid, nid, cid, ts }), bus_id: b };
}

// ── PWM duty correction (guide 2026-12-02, Part 3.2) ────────────────────────
// The driver board keeps the load on for DRIVER_DELAY_US after the ESP32 turns
// it off, so the load gets delay × freq extra percentage points. The delay is
// the `driver_delay_us` row of the settings table (default 327), one value for
// every channel; the server passes it in as driverDelayUs. Everything below
// derives from it — no stored table of floors that could go stale.
export const DUTY_STEP_PCT = 100 / 256;            // 0.390625 points per count

function delayUs(driverDelayUs) {
  const d = Number(driverDelayUs);
  if (!Number.isFinite(d) || d < 0 || d > 5000) {
    throw new Error('driver_delay_us setting is missing or invalid');
  }
  return d;
}
// Shortest load off-time per cycle at which the load still switches fully off
// (the `min_off_us` setting, 180 µs measured 2026-12-03). 0 = no cap.
function offUs(minOffUs) {
  const m = Number(minOffUs);
  if (minOffUs == null || !Number.isInteger(m) || m < 0 || m > 1000) {
    throw new Error('min_off_us setting is missing or invalid');
  }
  return m;
}
export const pwmOffsetPct = (freqHz, driverDelayUs) => delayUs(driverDelayUs) * freqHz / 10000;
// Lowest non-zero output reachable at this frequency.
export const pwmFloorPct = (freqHz, driverDelayUs) => pwmOffsetPct(freqHz, driverDelayUs) + DUTY_STEP_PCT;
// Highest output below steady-on at which the load still switches fully off.
export const pwmCapPct = (freqHz, minOffUs) => 100 - offUs(minOffUs) * freqHz / 10000;
// The limits as shown and enforced: the minimum rounds UP and the maximum DOWN
// to one decimal, so both are always reachable (cap spec 2026-12-03).
export const pwmMinShown = (freqHz, driverDelayUs) => Math.ceil(pwmFloorPct(freqHz, driverDelayUs) * 10 - 1e-9) / 10;
export const pwmMaxShown = (freqHz, minOffUs) => Math.floor(pwmCapPct(freqHz, minOffUs) * 10 + 1e-9) / 10;

// The level actually used for a target: 0 (off) and 100 (steady on) as asked,
// anything between clamped into [min, max] for the frequency. Throws when the
// settings leave no usable range at this frequency.
export function pwmLevel(targetPct, freqHz, driverDelayUs, minOffUs) {
  if (targetPct <= 0) return 0;
  if (targetPct >= 100) return 100;
  const min = pwmMinShown(freqHz, driverDelayUs);
  const max = pwmMaxShown(freqHz, minOffUs);
  if (min > max) {
    throw new Error(`PWM is not usable at ${freqHz} Hz with the current driver settings. Choose a lower frequency.`);
  }
  return Math.min(max, Math.max(min, targetPct));
}

// Target % at the load → the 0..255 count to send. 0 = off, 100 = steady on
// (no switching, so no delay). Takes an already clamped level (pwmLevel).
export function pwmDutyCount(targetPct, freqHz, driverDelayUs) {
  if (targetPct <= 0) return 0;
  if (targetPct >= 100) return 255;
  const n = Math.floor((targetPct - pwmOffsetPct(freqHz, driverDelayUs)) * 256 / 100 + 0.5);   // half up
  return Math.min(254, Math.max(1, n));             // 255 means steady on in the firmware
}

// Branch B — multi-channel actuator driver.
export function buildActuate({ tid, nid, port, mode, state, duty, level, dur = 0, freq, driverDelayUs, minOffUs, cid, ts }) {
  const p = parsePortNumber(port);
  if (!Number.isInteger(p) || p < 1 || p > 8) {
    throw new Error('port must map to OUT1..OUT8 (integer 1..8)');
  }
  const m = String(mode).toLowerCase();
  if (m !== 'bin' && m !== 'pwm') throw new Error(`mode must be "bin" or "pwm" (got "${mode}")`);

  const d = reqInt(dur, 'dur');
  if (d < 0) throw new Error('dur must be >= 0 (0 = hold indefinitely)');

  // t0 (Unix ms) is when the command was built, i.e. when the operator pressed
  // the button. The firmware echoes it as-is on started/stopped/completed ACKs
  // (2026-11-04), next to rx_ms (arrival), act_ms (output switched) and ts_ms
  // (ACK sent), so rx_ms − t0 is dashboard → node. It is not validated; command
  // age is still checked against ts.
  const cmd = { ...base('actuate', { tid, nid, cid, ts }), port: p, mode: m, dur: d, t0: Date.now() };

  if (m === 'bin') {
    const s = reqInt(state, 'state');
    if (s !== 0 && s !== 1) throw new Error('state must be 0 or 1 for mode "bin"');
    cmd.state = s;
  } else {
    // PWM takes the operator's OUTPUT LEVEL in percent at the load, never a raw
    // count (PWM correction guide, 2026-12-02). The driver module stays on for
    // a fixed ~327 µs after the ESP32 switches off, which adds delay × freq
    // percentage points at the load; pwmDutyCount() subtracts it before the
    // count is sent. A raw duty would bypass that, and mixing corrected and
    // uncorrected commands makes the output non-monotonic, so it is refused.
    if (duty != null && level == null) {
      throw new Error('PWM commands take an output level in percent ("level"), not a raw duty. Reload the dashboard.');
    }
    const lv = Number(level);
    if (level == null || level === '' || !Number.isFinite(lv) || lv < 0 || lv > 100) {
      throw new Error('Output level must be between 0 and 100');
    }
    // freq is REQUIRED on every PWM command: the correction is only right for
    // the frequency the output really runs at, and the node resets every output
    // to 1000 Hz when it reboots, so a remembered frequency can be wrong.
    const f = Number(freq);
    if (freq == null || freq === '' || !Number.isInteger(f) || f < 10 || f > 1000) {
      throw new Error('Frequency must be a whole number between 10 and 1000 Hz');
    }
    // Outside the usable range the level is clamped to its limits, the same
    // as the dashboard form, so nothing past them reaches the node.
    cmd.duty = pwmDutyCount(pwmLevel(lv, f, driverDelayUs, minOffUs), f, driverDelayUs);
    cmd.freq = f;
    // Forward an explicit state:0 in PWM mode: the firmware treats it as an
    // unconditional STOP regardless of duty. Only 0 is forwarded — a PWM "on"
    // is expressed by its duty alone. (Same rule, and same reason, as the edge.)
    if (state != null) {
      const s = reqInt(state, 'state');
      if (s === 0) cmd.state = 0;
    }
  }
  return cmd;
}

// Branch D — telemetry interval (firmware 2026-10-29). The node applies it at
// once, saves it per tenant, ACKs, then republishes disco with tlm_interval_ms.
export const INTERVAL_MIN_MS = 5_000;
export const INTERVAL_MAX_MS = 3_600_000;
export function buildSetInterval({ tid, nid, ms, cid, ts }) {
  const v = reqInt(ms, 'ms');
  if (v < INTERVAL_MIN_MS || v > INTERVAL_MAX_MS) {
    throw new Error(`ms must be ${INTERVAL_MIN_MS}..${INTERVAL_MAX_MS} (5 s – 1 h)`);
  }
  return { ...base('set_interval', { tid, nid, cid, ts }), ms: v };
}

// Branch C — sensor port mask toggle (up = enable, down = disable).
export function buildSensorPortToggle({ tid, nid, direction, chip, ch, cid, ts }) {
  const dir = String(direction).toLowerCase();
  if (dir !== 'up' && dir !== 'down') throw new Error('direction must be "up" or "down"');
  const c = reqInt(chip, 'chip');
  const k = reqInt(ch, 'ch');
  if (c < 0 || c > 3) throw new Error('chip must be 0..3 (0x48..0x4B)');
  if (k < 0 || k > 3) throw new Error('ch must be 0..3 (AIN0..AIN3)');
  return { ...base(`sensor_port_${dir}`, { tid, nid, cid, ts }), chip: c, ch: k };
}

// Single dispatch entry the HTTP route uses. `ctx` carries {tid, nid}; `params`
// is the branch-specific body. Throws on any invalid field (route → HTTP 400).
export function buildCommand(action, ctx, params = {}) {
  const a = String(action);
  switch (a) {
    case 'bus_recovery':
      return buildBusRecovery({ ...ctx, ...params });
    case 'actuate':
      return buildActuate({ ...ctx, ...params });
    case 'sensor_port_up':
      return buildSensorPortToggle({ ...ctx, direction: 'up', ...params });
    case 'sensor_port_down':
      return buildSensorPortToggle({ ...ctx, direction: 'down', ...params });
    case 'set_interval':
      return buildSetInterval({ ...ctx, ...params });
    default:
      throw new Error(
        `unknown action "${a}" — expected bus_recovery | actuate | sensor_port_up | sensor_port_down | set_interval`
      );
  }
}
