// 1730000000033_pwm_min_off.js
// PWM maximum cap (spec 2026-12-03).
//
// Above roughly 100 − min_off × f the load no longer switches fully off each
// cycle (scope tests U1–U4 on NODE-7E57F8 OUT1: off-times of ≈185 µs worked,
// ≈90 µs did not). The command builders clamp every PWM level into
// [minimum, 100 − min_off_us × f / 10000]; 0 and 100 stay allowed.
//
//   settings.min_off_us = 180   the shortest load off-time per cycle, in µs.
//                               0 = no cap. Missing or invalid → PWM refused.
//
// Additive only. Run on the cloud database FIRST, then the on-site one.
export const up = (pgm) => {
  pgm.sql(`
    INSERT INTO settings (key, value, description) VALUES
      ('min_off_us', '180'::jsonb,
       'Shortest load off-time per PWM cycle, in microseconds, at which the load still switches fully off '
       || '(scope tests 2026-12-03: 185 us worked, 90 us did not). Caps the PWM level at 100 - min_off_us x f / 10000. '
       || '0 = no cap. Specific to the LTV-217 / 60N03 driver modules.')
    ON CONFLICT (key) DO NOTHING;
  `);
};

export const down = (pgm) => {
  pgm.sql(`DELETE FROM settings WHERE key = 'min_off_us';`);
};
