// test-presence-lwt.mjs ─ a node reporting through one broker is not held
// Offline by the other broker's last will (2026-12-10: NODE-5EC404 showed grey
// on the laptop site while its board showed fresh readings).
//
// A will belongs to ONE broker connection. A node that moved to the on-site
// broker leaves 'offline' retained on the cloud one; the edge, subscribed to
// both, replayed it on every subscribe and nothing cleared it.
//
//   DATABASE_URL=…/x_test DATABASE_URL_OWNER=…/x_test node scripts/test-presence-lwt.mjs
// Throwaway *_test database only: provisions a node for tenant-123 (aquatech).
const owner = process.env.DATABASE_URL_OWNER ?? '';
if (!/_test(\?|$)/.test(owner) || !/_test(\?|$)/.test(process.env.DATABASE_URL ?? '')) {
  console.error('refusing: DATABASE_URL and DATABASE_URL_OWNER must both point at a *_test database');
  process.exit(2);
}
process.env.AUTO_PROVISION = 'true';
process.env.MQTT_URL = '';

const { adminPool, pool, drainWrites } = await import('../db/pool.js');
const { hydrate } = await import('../src/store.js');
const { ingestTelemetry, ingestStatus } = await import('../src/ingest.js');

let pass = 0, fail = 0;
const ok = (c, m, got) => { if (c) pass += 1; else { fail += 1; console.log(`  FAIL  ${m}  got: ${JSON.stringify(got)}`); } };
const settle = async () => { await drainWrites?.(); await new Promise((r) => setTimeout(r, 200)); };

await hydrate();
const nid = `NODE-${Math.random().toString(16).slice(2, 8).toUpperCase()}`;
const tlm = () => ({ t: 'tlm', v: 1, tid: 'tenant-123', nid, ts: Date.now() / 1000,
  adc: [{ a: '0x48', p: [[0, 12000, 0]] }] });

const first = await ingestTelemetry(tlm(), { origin: 'local' });
ok(first.ok, 'telemetry provisions the node', first);
const lwtRow = async () => (await adminPool.query(
  "SELECT lwt_online FROM devices WHERE node_id = $1", [nid])).rows[0]?.lwt_online;

// The cloud broker's will fires live when the node leaves it for the on-site one.
await ingestStatus({ t: 'lwt', status: 'offline', tid: 'tenant-123', nid }, { origin: 'cloud' });
const { store } = await import('../src/store.js');
const node = () => store.devices.find((d) => d.nodeId === nid);
ok(node().status === 'offline', 'a live offline will marks the node Offline at once', node().status);
await settle();   // real packets are seconds apart; let the will's write land first

// …then it keeps reporting through the on-site broker.
await ingestTelemetry(tlm(), { origin: 'local' });
await settle();
ok(node().lwtOnline === true && node().status !== 'offline', 'live telemetry through the other broker brings it back', [node().lwtOnline, node().status]);
ok(await lwtRow() === true, 'and the database row (synced to the cloud) says online too', await lwtRow());

// The edge (re)subscribes to the cloud broker: the old will is replayed, retained.
await ingestStatus({ t: 'lwt', status: 'offline', tid: 'tenant-123', nid }, { origin: 'cloud', retained: true });
ok(node().lwtOnline === true && node().status !== 'offline', 'a RETAINED offline will is a replay, not a disconnect', [node().lwtOnline, node().status]);

// A real drop while subscribed still counts.
await ingestStatus({ t: 'lwt', status: 'offline', tid: 'tenant-123', nid }, { origin: 'local' });
ok(node().status === 'offline', 'a live offline will still takes the node Offline', node().status);

await settle();
await adminPool.query('DELETE FROM devices WHERE node_id = $1', [nid]);
await pool.end?.(); await adminPool.end?.();
console.log(`\n${fail ? 'FAIL' : 'PASS'}  ${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
