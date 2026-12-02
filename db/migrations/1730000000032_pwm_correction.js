// 1730000000032_pwm_correction.js
// PWM duty correction (implementation guide 2026-12-02).
//
// The driver module keeps a load switched on for ~327 µs after the ESP32 turns
// it off, so the load gets delay × frequency more on-time than commanded. The
// platform now takes the operator's OUTPUT LEVEL (percent at the load) and sends
// a count reduced by that error (src/commands.js / api/_commands.js).
//
//   settings                 global key/value settings. One row for now:
//                            driver_delay_us = 327, applied to every channel.
//                            Change it with one UPDATE on the cloud database;
//                            the sync worker carries it to the on-site one, and
//                            drift-check fails while the two disagree.
//   commands.level_pct       the level the operator asked for (duty_sent and
//                            freq are in payload). NULL on rows written before
//                            this change, which were uncorrected and are left
//                            as they are.
//   actuators.level_pct      the level last commanded on the output, so the card
//                            can show the operator's number when the node's
//                            reported duty still matches it.
//
// Additive only. Run on the cloud database FIRST, then the on-site one.
export const up = (pgm) => {
  pgm.sql(`
    CREATE TABLE IF NOT EXISTS settings (
      key         text PRIMARY KEY,
      value       jsonb NOT NULL,
      description text,
      updated_at  timestamptz NOT NULL DEFAULT now()
    );
    DROP TRIGGER IF EXISTS trg_settings_updated ON settings;
    CREATE TRIGGER trg_settings_updated BEFORE UPDATE ON settings
      FOR EACH ROW EXECUTE FUNCTION set_updated_at();

    INSERT INTO settings (key, value, description) VALUES
      ('driver_delay_us', '327'::jsonb,
       'Turn-off delay of the actuator driver module in microseconds (mean of 3 boards, 312-342). '
       || 'Applied to every PWM channel by the duty correction. Specific to the LTV-217 / 60N03 driver modules.')
    ON CONFLICT (key) DO NOTHING;

    -- Readable by the API roles, writable only by the owner. Row-level security
    -- is on with SELECT-only policies, so no other role (e.g. Supabase's public
    -- API roles) can read or change it.
    ALTER TABLE settings ENABLE ROW LEVEL SECURITY;
    DROP POLICY IF EXISTS settings_read ON settings;
    CREATE POLICY settings_read ON settings FOR SELECT TO senseable_app, senseable_ro USING (true);
    -- Default privileges may hand the API roles write access to new tables;
    -- TRUNCATE in particular ignores row-level security, so revoke explicitly.
    REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON settings FROM senseable_app, senseable_ro;
    GRANT SELECT ON settings TO senseable_app, senseable_ro;

    ALTER TABLE commands  ADD COLUMN IF NOT EXISTS level_pct numeric(5,2);
    ALTER TABLE actuators ADD COLUMN IF NOT EXISTS level_pct numeric(5,2);
    ALTER TABLE commands  DROP CONSTRAINT IF EXISTS commands_level_pct_check;
    ALTER TABLE commands  ADD CONSTRAINT commands_level_pct_check
      CHECK (level_pct IS NULL OR level_pct BETWEEN 0 AND 100);
    ALTER TABLE actuators DROP CONSTRAINT IF EXISTS actuators_level_pct_check;
    ALTER TABLE actuators ADD CONSTRAINT actuators_level_pct_check
      CHECK (level_pct IS NULL OR level_pct BETWEEN 0 AND 100);
    COMMENT ON COLUMN commands.level_pct IS
      'PWM output level the operator asked for, percent at the load. The corrected count sent is payload->duty, at payload->freq. NULL before 2026-12-02 (uncorrected).';
    COMMENT ON COLUMN actuators.level_pct IS
      'PWM output level last commanded, percent at the load. Shown only while the node-reported duty still matches it.';
  `);
};

export const down = (pgm) => {
  pgm.sql(`
    ALTER TABLE actuators DROP CONSTRAINT IF EXISTS actuators_level_pct_check;
    ALTER TABLE commands  DROP CONSTRAINT IF EXISTS commands_level_pct_check;
    ALTER TABLE actuators DROP COLUMN IF EXISTS level_pct;
    ALTER TABLE commands  DROP COLUMN IF EXISTS level_pct;
    DROP TABLE IF EXISTS settings;
  `);
};
