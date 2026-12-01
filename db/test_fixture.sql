-- test_fixture.sql — FOR THROWAWAY TEST DATABASES ONLY (scripts/run-cloudfirst-tests.sh).
-- Never run this against Supabase or the on-site database. Run after seed.sql.
-- Two organizations, so isolation can be tested; no members, hardware or
-- configuration (tests create what they need).
INSERT INTO tenants(slug, org_code, name, status, plan, max_users) VALUES
  ('aquatech','AQUA-7421','AquaTech Hatchery Corp','active','Pilot',6),
  ('llba','LLBA-3309','Lapu-Lapu Bay Aquafarms','active','Pilot',4)
ON CONFLICT (slug) DO NOTHING;
