// test-pwm-correction.mjs ─ the PWM duty correction (guide 2026-12-02) and the
// maximum cap (spec 2026-12-03) in all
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

const D = 327;   // driver_delay_us
const M = 180;   // min_off_us
let pass = 0, fail = 0;
const ok = (c, m, got) => { if (c) pass += 1; else { fail += 1; console.log(`  FAIL  ${m}${got !== undefined ? `  got: ${JSON.stringify(got)}` : ''}`); } };
const build = (b, p) => {
  try { return b.buildCommand('actuate', { tid: 't-1', nid: 'NODE-ABCDEF' }, { port: 1, mode: 'pwm', driverDelayUs: D, minOffUs: M, ...p }); }
  catch (e) { return { error: e.message }; }
};

console.log('── guide Part 6 unit test vectors (327 µs, half up), with the cap (180 µs) ──');
// The guide's "reject" cases are now clamped to the minimum (count 1), and
// 99 % at 100 Hz to the 98.2 % maximum (count 243, was 245).
const VECTORS = [
  [50, 10, 21], [50, 50, 124], [50, 90, 226],
  [100, 10, 17], [100, 25, 56], [100, 50, 120], [100, 90, 222], [100, 99, 243], [100, 3, 1],
  [200, 10, 9], [200, 50, 111], [200, 90, 214], [200, 5, 1],
  [500, 25, 22], [500, 50, 86], [500, 10, 1],
  [10, 0, 0], [1000, 0, 0], [10, 100, 255], [1000, 100, 255],
];
for (const [f, t, want] of VECTORS) {
  for (const [name, b] of [['edge', edge], ['cloud', cloud]]) {
    const r = build(b, { level: t, freq: f });
    const got = r.error ? 'reject' : r.duty;
    ok(got === want, `${name}: ${t}% at ${f} Hz → ${want}`, got);
    if (!r.error) ok(r.freq === f, `${name}: freq ${f} is sent as a number`, r.freq);
  }
  const u = ui.pwmDutyCount(ui.pwmLevel(t, f, D, M), f, D);
  ok(u === want, `dashboard: ${t}% at ${f} Hz → ${want}`, u);
}

console.log('── cap spec 5: min, max, count at max, count at 50 % ──');
// 10 Hz: the spec lists 255 at the max, but a count of 255 means steady on in
// the firmware, so every level below 100 % is capped at 254 (unchanged rule).
const TABLE = {
  10: [0.8, 99.8, 254, 127], 20: [1.1, 99.6, 253, 126], 50: [2.1, 99.1, 250, 124], 75: [2.9, 98.6, 246, 122],
  100: [3.7, 98.2, 243, 120], 150: [5.3, 97.3, 237, 115], 200: [7.0, 96.4, 230, 111], 300: [10.3, 94.6, 217, 103],
  400: [13.5, 92.8, 204, 95], 500: [16.8, 91.0, 191, 86], 750: [25.0, 86.5, 159, 65], 1000: [33.1, 82.0, 126, 44],
};
for (const [f, [lo, hi, dMax, d50]] of Object.entries(TABLE)) {
  ok(ui.floorDisplay(+f, D) === lo && ui.maxDisplay(+f, M) === hi, `dashboard: ${f} Hz shows min ${lo} · max ${hi}`, [ui.floorDisplay(+f, D), ui.maxDisplay(+f, M)]);
  ok(edge.pwmMinShown(+f, D) === lo && edge.pwmMaxShown(+f, M) === hi, `server: ${f} Hz limits ${lo} / ${hi}`, [edge.pwmMinShown(+f, D), edge.pwmMaxShown(+f, M)]);
  for (const [name, b] of [['edge', edge], ['cloud', cloud]]) {
    const at = build(b, { level: hi, freq: +f }).duty, mid = build(b, { level: 50, freq: +f }).duty;
    ok(at === dMax && mid === d50, `${name}: ${f} Hz → ${dMax} at max, ${d50} at 50 %`, [at, mid]);
  }
}
ok(JSON.stringify(ui.PWM_PRESETS) === JSON.stringify([10, 20, 50, 75, 100, 150, 200, 300, 500, 1000]) && ui.PWM_DEFAULT_FREQ === 100, 'presets and 100 Hz default');

console.log('── cap spec 5: clamp cases ──');
for (const [t, f, lvl, duty, m] of [
  [95, 500, 91.0, 191, '95 % at 500 Hz → 91.0 %'],
  [90, 1000, 82.0, 126, '90 % at 1000 Hz → 82.0 %'],
  [99, 100, 98.2, 243, '99 % at 100 Hz → 98.2 %'],
  [10, 500, 16.8, 1, '10 % at 500 Hz → raised to 16.8 %'],
  [100, 1000, 100, 255, '100 % allowed (steady on)'],
  [0, 1000, 0, 0, '0 % allowed (off)'],
]) {
  ok(edge.pwmLevel(t, f, D, M) === lvl && cloud.pwmLevel(t, f, D, M) === lvl && ui.pwmLevel(t, f, D, M) === lvl,
    `level: ${m}`, [edge.pwmLevel(t, f, D, M), cloud.pwmLevel(t, f, D, M), ui.pwmLevel(t, f, D, M)]);
  ok(build(edge, { level: t, freq: f }).duty === duty && build(cloud, { level: t, freq: f }).duty === duty, `count ${duty}: ${m}`);
}
ok(build(edge, { level: 99, freq: 100, minOffUs: 0 }).duty === 245 && ui.pwmLevel(99, 100, D, 0) === 99, 'min_off_us = 0 → no cap (99 % at 100 Hz sends 245)');
{
  const r = build(edge, { level: 50, freq: 1000, minOffUs: 700 });   // min 33.1 > max 30.0
  ok(r.error === 'PWM is not usable at 1000 Hz with the current driver settings. Choose a lower frequency.', 'min above max → refused, never sent', r);
  ok(build(cloud, { level: 50, freq: 1000, minOffUs: 700 }).error === r.error && ui.pwmLevel(50, 1000, D, 700) === null, 'cloud and dashboard agree on the unusable range');
}

console.log('── every frequency 10–1000 Hz, every level the form offers ──');
let checked = 0, nonMono = 0, uiMismatch = 0, offered = 0, refusedOffered = 0, outside = 0, roundTrip = 0;
for (let f = 10; f <= 1000; f += 1) {
  const lo = ui.floorDisplay(f, D), hi = ui.maxDisplay(f, M);
  const atLo = build(edge, { level: lo, freq: f }).duty, atHi = build(edge, { level: hi, freq: f }).duty;
  // Outside the range the server sends exactly what it sends at the limit.
  for (const t of [Math.round((lo - 0.1) * 10) / 10, lo / 2])
    if (t > 0 && build(edge, { level: t, freq: f }).duty !== atLo) outside += 1;
  for (const t of [Math.round((hi + 0.1) * 10) / 10, 99.9])
    if (t < 100 && t > hi && build(edge, { level: t, freq: f }).duty !== atHi) outside += 1;
  // Off-time at the max is min_off_us less at most half a count step: the count
  // rounds half up (spec 3), so the load can get up to 0.2 points over the max.
  const halfStepUs = 0.5 / 256 * 1e6 / f;
  if (atHi < 254 && (1 - ui.levelFromReport(atHi, f, D) / 100) * 1e6 / f < M - halfStepUs - 1e-6) outside += 1;
  let prev = -1;
  for (let t10 = Math.round(lo * 10); t10 <= Math.round(hi * 10); t10 += f % 7 === 0 ? 1 : 7) {   // full 0.1 sweep on every 7th frequency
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
ok(outside === 0, 'levels outside the range send the limit\'s count; the max keeps 180 µs off, less ≤ half a step', outside);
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
  [{ level: 50, freq: 100, minOffUs: undefined }, /min_off_us/, 'no min_off_us setting → refused, never sent uncapped'],
  [{ level: 50, freq: 100, minOffUs: null }, /min_off_us/, 'min_off_us null → refused'],
  [{ level: 50, freq: 100, minOffUs: 1.5 }, /min_off_us/, 'fractional min_off_us → refused'],
  [{ level: 50, freq: 100, minOffUs: 1001 }, /min_off_us/, 'min_off_us above 1000 → refused'],
  [{ level: 50, freq: 100, minOffUs: -1 }, /min_off_us/, 'negative min_off_us → refused'],
]) {
  const r = build(edge, p);
  ok(r.error && re.test(r.error), m, r);
  const rc = build(cloud, p);
  ok(rc.error === r.error, `cloud refuses identically: ${m}`, rc);
}
const stop = build(edge, { level: 0, freq: 100, state: 0 });
ok(stop.duty === 0 && stop.state === 0 && stop.freq === 100, 'stop: duty 0 with the state:0 guard and freq', stop);
const bin = edge.buildCommand('actuate', { tid: 't', nid: 'n' }, { port: 1, mode: 'bin', state: 1, level: 50, freq: 100 });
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
