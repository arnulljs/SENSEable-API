// 1730000000031_actuator_freq.js
// Per-output PWM frequency (firmware 2026-11-23). Each PWM output can now run at
// its own frequency, 10–1000 Hz. Two nullable columns on actuators:
//   freq          the frequency the output is currently set to (Hz), reported by
//                 the node's retained config. NULL until a config says otherwise;
//                 the node resets every output to 1000 Hz on reboot.
//   last_ack_msg  the text of the most recent ACK for this output, so a failure
//                 reason ("Frequency out of range…", "…not achievable by the
//                 hardware; output unchanged") shows on the output card itself,
//                 not only in Notifications. Cleared when a new command starts
//                 and on a successful ACK.
// Both are additive and nullable, so existing rows and the old wire format are
// unaffected. Run on the cloud database FIRST, then the on-site one.
export const up = (pgm) => {
  pgm.sql(`
    ALTER TABLE actuators
      ADD COLUMN IF NOT EXISTS freq          smallint,
      ADD COLUMN IF NOT EXISTS last_ack_msg  text;
    ALTER TABLE actuators DROP CONSTRAINT IF EXISTS actuators_freq_check;
    ALTER TABLE actuators
      ADD CONSTRAINT actuators_freq_check CHECK (freq IS NULL OR freq BETWEEN 10 AND 1000);
    COMMENT ON COLUMN actuators.freq IS
      'Current PWM frequency in Hz (10-1000), from the node''s config. NULL = unknown/default 1000.';
    COMMENT ON COLUMN actuators.last_ack_msg IS
      'Text of the most recent ACK (e.g. a failure reason), for display on the output card.';
  `);
};

export const down = (pgm) => {
  pgm.sql(`
    ALTER TABLE actuators DROP CONSTRAINT IF EXISTS actuators_freq_check;
    ALTER TABLE actuators
      DROP COLUMN IF EXISTS freq,
      DROP COLUMN IF EXISTS last_ack_msg;
  `);
};
