// test-pwm-correction.mjs ─ the PWM duty correction (guide 2026-12-02) in all
// three places it is computed, with no database or broker:
//   edge builder        src/commands.js
//   cloud builder       SENSEable/api/_commands.js
//   dashboard           SENSEable/src/lib/actuation.js (ranges, display)
//
//   WEB_REPO=../SENSEable node scripts/test-pwm-correction.mjs
import path from 'node:path';
import { pathToFileURL, fileURLToPath } from 'node:url';

const API = path.resolve(fileURLToPath(import.meta.url), '..', '..');
const WEB = path.resolve(process.env.WEB_REPO ?? path.join(API, '..', 'SENSEable'));
const edge = await import(pathToFileURL(path.join(API, 'src', 'commands.js')).href);
const cloud = await import(pathToFileURL(path.join(WEB, 'api', '_commands.js')).href);
const ui = await import(pathToFileURL(path.join(WEB, 'src', 'lib', 'actuation.js')).href);

const D = 327;
let pass = 0, fail = 0;
const ok = (c, m, got) => { if (c) pass += 1; else { fail += 1; console.log(`  FAIL  ${m}${got !== undefined ? `  got: ${JSON.stringify(got)}` : ''}`); } };
const build = (b, p) => {
  try { return b.buildCommand('actuate', { tid: 't-1', nid: 'NODE-ABCDEF' }, { port: 1, mode: 'pwm', driverDelayUs: D, ...p }); }
  catch (e) { return { error: e.message }; }
};

console.log('── guide Part 6 unit test vectors (DRIVER_DELAY_US = 327, half up) ──');
const VECTORS = [
  [50, 10, 21], [50, 50, 124], [50, 90, 226],
  [100, 10, 17], [100, 25, 56], [100, 50, 120], [100, 90, 222], [100, 99, 245], [100, 3, 'reject'],
  [200, 10, 9], [200, 50, 111], [200, 90, 214], [200, 5, 'reject'],
  [500, 25, 22], [500, 50, 86], [500, 10, 'reject'],
  [10, 0, 0], [1000, 0, 0], [10, 100, 255], [1000, 100, 255],
];
for (const [f, t, want] of VECTORS) {
  for (const [name, b] of [['edge', edge], ['cloud', cloud]]) {
    const r = build(b, { level: t, freq: f });
    const got = r.error ? 'reject' : r.duty;
    ok(got === want, `${name}: ${t}% at ${f} Hz → ${want}`, got);
    if (!r.error) ok(r.freq === f, `${name}: freq ${f} is sent as a number`, r.freq);
  }
  const u = ui.pwmDutyCount(t, f, D);
  ok((u === null ? 'reject' : u) === want, `dashboard: ${t}% at ${f} Hz → ${want}`, u);
}
ok(build(edge, { level: 5, freq: 200 }).error === 'Output level 5% is below the minimum of 7.0% at 200 Hz. Lower the frequency for finer low-end control.',
  'below-floor message names the minimum, rounded up');

console.log('── guide 4.3 range table (floor rounded up, top rounded down) ──');
const TABLE = { 10: [0.8, 99.6], 20: [1.1, 99.3], 50: [2.1, 98.3], 75: [2.9, 97.5], 100: [3.7, 96.7],
  150: [5.3, 95.0], 200: [7.0, 93.4], 300: [10.3, 90.1], 500: [16.8, 83.6], 1000: [33.1, 67.3] };
for (const [f, [lo, hi]] of Object.entries(TABLE)) {
  ok(ui.floorDisplay(+f, D) === lo && ui.topDisplay(+f, D) === hi, `${f} Hz shows ${lo}–100 %, top ${hi}`, [ui.floorDisplay(+f, D), ui.topDisplay(+f, D)]);
}
ok(JSON.stringify(ui.PWM_PRESETS) === JSON.stringify(Object.keys(TABLE).map(Number)) && ui.PWM_DEFAULT_FREQ === 100, 'presets and 100 Hz default');

console.log('── every frequency 10–1000 Hz, every level the form offers ──');
let checked = 0, nonMono = 0, uiMismatch = 0, offered = 0, refusedOffered = 0, belowAccepted = 0, roundTrip = 0;
for (let f = 10; f <= 1000; f += 1) {
  const lo = ui.floorDisplay(f, D);
  // The level just below the displayed floor must be refused by the server.
  const below = Math.round((lo - 0.1) * 10) / 10;
  if (below > 0 && !build(edge, { level: below, freq: f }).error && below < edge.pwmFloorPct(f, D)) belowAccepted += 1;
  let prev = -1;
  for (let t10 = Math.round(lo * 10); t10 <= 1000; t10 += f % 7 === 0 ? 1 : 7) {   // full 0.1 sweep on every 7th frequency
    const t = t10 / 10; offered += 1;
    const e = build(edge, { level: t, freq: f });
    if (e.error) { refusedOffered += 1; continue; }
    const c = build(cloud, { level: t, freq: f });
    if (c.duty !== e.duty) uiMismatch += 1;
    if (ui.pwmDutyCount(t, f, D) !== e.duty) uiMismatch += 1;
    if (e.duty < prev) nonMono += 1;
    prev = e.duty;
    // What the load gets (count share + driver delay) is within one step of the target.
    const atLoad = ui.levelFromReport(e.duty, f, D);
    if (t < 100 && Math.abs(atLoad - t) > ui.DUTY_STEP_PCT / 2 + 1e-9 && e.duty !== 254) roundTrip += 1;
    checked += 1;
  }
}
ok(refusedOffered === 0, `every level offered by the form (${offered}) is accepted by the server`, refusedOffered);
ok(belowAccepted === 0, 'levels below the true floor are refused', belowAccepted);
ok(uiMismatch === 0, `edge, cloud and dashboard compute the same count (${checked} cases)`, uiMismatch);
ok(nonMono === 0, 'raising the level never lowers the count (monotonic)', nonMono);
ok(roundTrip === 0, 'the load receives the target within half a step (±0.2 points)', roundTrip);

console.log('── refusals and binary mode ──');
for (const [p, re, m] of [
  [{ duty: 128, freq: 100 }, /output level in percent/, 'raw duty is refused'],
  [{ level: 50 }, /Frequency must be a whole number/, 'freq is required on every PWM command'],
  [{ level: 50, freq: 100.5 }, /Frequency must be a whole number/, 'fractional freq is refused'],
  [{ level: 50, freq: 5 }, /Frequency must be a whole number/, 'freq below 10 Hz is refused'],
  [{ level: -1, freq: 100 }, /between 0 and 100/, 'negative level is refused'],
  [{ level: 'abc', freq: 100 }, /between 0 and 100/, 'non-numeric level is refused'],
  [{ level: 50, freq: 100, driverDelayUs: undefined }, /driver_delay_us/, 'no delay setting → refused, never sent uncorrected'],
]) {
  const r = build(edge, p);
  ok(r.error && re.test(r.error), m, r);
  const rc = build(cloud, p);
  ok(rc.error === r.error, `cloud refuses identically: ${m}`, rc);
}
const stop = build(edge, { level: 0, freq: 100, state: 0 });
ok(stop.duty === 0 && stop.state === 0 && stop.freq === 100, 'stop: duty 0 with the state:0 guard and freq', stop);
const bin = edge.buildCommand('actuate', { tid: 't', nid: 'n' }, { port: 1, mode: 'bin', state: 1, level: 50, freq: 100, driverDelayUs: D });
ok(bin.duty === undefined && bin.freq === undefined && bin.state === 1, 'binary mode: no correction, no duty, no freq', bin);

console.log('── displaying what the node reports (guide 3.6) ──');
ok(Math.abs(ui.levelFromReport(120, 100, D) - 50.14) < 0.01, 'duty 120 at 100 Hz shows ≈50.1 %', ui.levelFromReport(120, 100, D));
ok(ui.levelFromReport(0, 100, D) === 0 && ui.levelFromReport(255, 1000, D) === 100, '0 and 255 show 0 % and 100 % (no offset)');
const a50 = { mode: 'pwm', duty: 120, freq: 100, levelPct: 50 };
ok(ui.currentLevel(a50, D) === 50, "the operator's 50 % is shown while the node's duty matches it");
ok(Math.abs(ui.currentLevel({ ...a50, freq: 1000 }, D) - 79.6) < 0.1,
  'after a reboot reset the node to 1000 Hz, the real level is shown instead', ui.currentLevel({ ...a50, freq: 1000 }, D));

console.log(`\n${fail ? 'FAIL' : 'PASS'}  ${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
