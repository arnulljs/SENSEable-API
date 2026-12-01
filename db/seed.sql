-- seed.sql
-- The only rows a fresh database needs before anyone can sign up. Idempotent.
-- Run as the OWNER (bypasses RLS):
--
--   psql "postgres://senseable_owner:PASS@localhost:5432/senseable" -f db/seed.sql
--
-- Everything else is created by use, never by a seed file:
--   organizations  signup (SENSEable api/orgs.js), with their own mqtt_tid
--   members        Supabase Auth invites
--   hardware       discovered from the first packets (src/provision.js)
--   formulas, sensor profiles, map layouts   saved by the organization
--
-- This file used to also create two demo organizations, three demo log-ins
-- (with their passwords written here), demo formulas and demo sensor profiles.
-- On a real deployment those showed up as if they were the organization's own
-- data, so they are gone. Test fixtures live in db/test_fixture.sql.

INSERT INTO roles(role_id, role_name, tier, description) VALUES
  ('designer','Designer',2,'Client admin. Full operational access plus interactive-map editing.'),
  ('operator','Operator',3,'Operational access. Views map read-only.')
ON CONFLICT (role_id) DO NOTHING;
