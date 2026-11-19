// 1730000000029_actuation_history.js
// Actuation history (panel recommendation): one row per actuate command with
// who sent it, when, at what strength, whether it ran to the end, and for how
// long. The command log (migration 003) already holds one row per command; it
// kept only the LATEST ack status, so a run that started and then completed
// left no trace of when it started, and nothing said who pressed the button.
//
//   issued_by_name / issued_by_role  who sent it, captured at send time (a
//                                    snapshot: renaming or removing the member
//                                    later does not rewrite the history)
//   issued_via                       'cloud' (Vercel, verified sign-in),
//                                    'edge' (on-site dashboard), 'system'
//   started_at / ended_at            when the 'started' and the terminal ack
//                                    reached the backend
//   node_started_ms / node_ended_ms  the node's own act_ms on those acks: when
//                                    the output actually switched on and off,
//                                    on the node's clock (firmware 2026-11-04)
//
// actuation_history() derives everything else at read time, so both API tiers
// (Vercel and the edge) return identical rows from one definition. It is
// SECURITY INVOKER on purpose: it runs with the caller's rights, so row-level
// security on commands/devices/actuators still decides what a tenant sees. (A
// view would run as its owner and bypass RLS.)
//
// Run on the cloud database FIRST, then the on-site one (sync copies columns
// that exist on both).
export const up = (pgm) => {
  pgm.sql(`
ALTER TABLE commands
  ADD COLUMN IF NOT EXISTS issued_by_name  text,
  ADD COLUMN IF NOT EXISTS issued_by_role  text,
  ADD COLUMN IF NOT EXISTS issued_via      text,
  ADD COLUMN IF NOT EXISTS started_at      timestamptz,
  ADD COLUMN IF NOT EXISTS ended_at        timestamptz,
  ADD COLUMN IF NOT EXISTS node_started_ms bigint,
  ADD COLUMN IF NOT EXISTS node_ended_ms   bigint;

CREATE INDEX IF NOT EXISTS ix_commands_actuate_port
  ON commands (device_id, port, created_at) WHERE action = 'actuate';

-- Result vocabulary (complete = true / false / NULL while still unknown):
--   completed            timed run reached its auto-off               true
--   stopped              held run ended by a Stop (or node 'stopped') true
--   stopped early        timed run cut by a Stop before its end       false
--   replaced             a newer Start took over a held output        true
--   replaced early       a newer Start cut a timed run short          false
--   running              on now (held, or timed within its window)    NULL
--   no completion report timed run with no end ack after its window   NULL
--   done                 a Stop command the node acknowledged         true
--   failed / expired     node refused or could not run it             false
--   not delivered        never reached the broker (bridge gave up)    false
--   no response          delivered, node never answered (>5 min)      false
--   pending              sent, waiting for the node                   NULL
CREATE OR REPLACE FUNCTION actuation_history(
  p_device_id uuid        DEFAULT NULL,
  p_port      integer     DEFAULT NULL,
  p_since     timestamptz DEFAULT NULL,
  p_until     timestamptz DEFAULT NULL,
  p_limit     integer     DEFAULT 500
)
RETURNS TABLE (
  command_id uuid, cid text, device_id uuid, node_id text, device_name text,
  port smallint, actuator_name text, kind text, mode text, state smallint,
  duty smallint, duty_pct smallint, requested_ms bigint,
  issued_by_name text, issued_by_role text, issued_via text,
  sent_at timestamptz, delivered_at timestamptz, started_at timestamptz, ended_at timestamptz,
  ack_status text, ack_msg text, result text, complete boolean,
  ran_ms bigint, ran_source text, ended_by_cid text
)
LANGUAGE sql
STABLE
SECURITY INVOKER
SET search_path = public, pg_temp
AS $fn$
WITH base AS (
  SELECT c.*,
         (c.payload->>'dur')::bigint                         AS req_ms,
         (c.payload->>'state')::smallint                     AS st,
         (c.payload->>'duty')::smallint                      AS dy,
         CASE WHEN (c.payload->>'state') = '0'
                OR (c.payload->>'mode' = 'pwm' AND coalesce((c.payload->>'duty')::int, 0) = 0)
              THEN 'stop' ELSE 'start' END                   AS knd,
         c.status::text IN ('completed','stopped','success','failed','error','expired') AS term
    FROM commands c
   WHERE c.action = 'actuate'
     AND (p_device_id IS NULL OR c.device_id = p_device_id)
     AND (p_port IS NULL OR c.port = p_port)
     -- Rows before the window are never shown, but every row needs the command
     -- AFTER it (window below), so only the lower bound is applied here.
     AND c.created_at >= coalesce(p_since, '-infinity'::timestamptz)
),
seq AS (
  SELECT b.*,
         lead(b.cid)             OVER w AS nx_cid,
         lead(b.knd)             OVER w AS nx_kind,
         lead(b.created_at)      OVER w AS nx_created,
         lead(b.started_at)      OVER w AS nx_started,
         lead(b.ended_at)        OVER w AS nx_ended,
         lead(b.node_started_ms) OVER w AS nx_node_started,
         lead(b.node_ended_ms)   OVER w AS nx_node_ended,
         -- When the output started, on the best clock available.
         coalesce(to_timestamp(b.node_started_ms / 1000.0), b.started_at,
                  b.published_at, b.created_at)                      AS t_on
    FROM base b
  WINDOW w AS (PARTITION BY b.device_id, b.port ORDER BY b.created_at, b.cid)
),
ends AS (
  SELECT s.*,
         -- When the output went off. Own terminal ack first; otherwise the next
         -- command on the same output ended it. Never the next command's time
         -- when this one already ended on its own.
         CASE WHEN s.term THEN s.node_ended_ms
              ELSE coalesce(s.nx_node_started, s.nx_node_ended) END    AS end_node_ms,
         CASE WHEN s.term THEN s.ended_at
              ELSE coalesce(s.nx_started, s.nx_ended, s.nx_created) END AS end_arrival,
         now() - s.created_at                                           AS age
    FROM seq s
),
timed AS (
  SELECT e.*,
         -- How long the output was on. Node clock when both ends carry it
         -- (the node's clock offset cancels, ms-accurate); otherwise ack arrival
         -- times, which include delivery delay (seconds on the cloud path).
         CASE WHEN e.node_started_ms IS NOT NULL AND e.end_node_ms IS NOT NULL
                   AND e.end_node_ms >= e.node_started_ms
              THEN e.end_node_ms - e.node_started_ms END                   AS ran_node,
         CASE WHEN e.started_at IS NOT NULL AND e.end_arrival IS NOT NULL
                   AND e.end_arrival >= e.started_at
              THEN (extract(epoch FROM e.end_arrival - e.started_at) * 1000)::bigint END AS ran_arr
    FROM ends e
),
judged AS (
  SELECT t.*,
         coalesce(t.ran_node, t.ran_arr)                                   AS ran,
         -- Allowed shortfall before a timed run counts as cut short.
         CASE WHEN t.ran_node IS NOT NULL THEN 1000 ELSE 10000 END         AS tol,
    CASE
      WHEN t.status::text IN ('failed','error')                  THEN 'failed'
      WHEN t.status::text = 'expired'                           THEN 'expired'
      WHEN t.status::text = 'pending' THEN
        CASE WHEN t.published_at IS NULL AND t.age > interval '270 seconds' THEN 'not delivered'
             WHEN t.age > interval '300 seconds'                             THEN 'no response'
             ELSE 'pending' END
      WHEN t.knd = 'stop'                                         THEN 'done'
      WHEN t.status::text IN ('completed','success')              THEN 'completed'
      WHEN t.status::text = 'stopped' THEN 'stopped'      -- refined below for timed runs
      WHEN t.nx_cid IS NOT NULL THEN
        CASE WHEN t.nx_kind = 'stop' THEN 'stopped' ELSE 'replaced' END   -- refined below
      WHEN coalesce(t.req_ms, 0) = 0                              THEN 'running'
      WHEN now() < t.t_on + make_interval(secs => t.req_ms / 1000.0 + 120) THEN 'running'
      ELSE 'no completion report'
    END AS res0
  FROM timed t
),
final AS (
  SELECT j.*,
    CASE
      -- A timed run that ended (by node 'stopped', a Stop, or a newer Start):
      -- short of its duration = cut short; otherwise it had already run its
      -- course and only the completion ack is missing.
      WHEN j.res0 IN ('stopped','replaced') AND coalesce(j.req_ms, 0) > 0 THEN
        CASE WHEN j.ran IS NULL AND j.term THEN 'stopped'
             WHEN j.ran IS NULL THEN j.res0
             WHEN j.ran < j.req_ms - j.tol THEN CASE WHEN j.res0 = 'replaced' THEN 'replaced early' ELSE 'stopped early' END
             WHEN j.term THEN 'stopped'
             ELSE 'no completion report' END
      ELSE j.res0
    END AS res
  FROM judged j
)
SELECT j.command_id, j.cid, j.device_id, d.node_id, d.name, j.port, a.name,
       j.knd, j.payload->>'mode', j.st, j.dy,
       CASE WHEN j.dy IS NULL THEN NULL ELSE round(j.dy * 100.0 / 255)::smallint END,
       j.req_ms, j.issued_by_name, j.issued_by_role, j.issued_via,
       j.created_at, j.published_at, j.started_at,
       coalesce(j.ended_at, CASE WHEN j.res IN ('stopped','stopped early','replaced','replaced early')
                                 THEN j.end_arrival END),
       j.status::text, j.msg, j.res,
       CASE WHEN j.res IN ('completed','stopped','replaced','done') THEN true
            WHEN j.res IN ('running','pending','no completion report') THEN NULL
            ELSE false END,
       CASE
         WHEN j.knd = 'stop' OR j.res IN ('failed','expired','not delivered','no response','pending') THEN NULL
         WHEN j.ran IS NOT NULL THEN j.ran
         WHEN j.res = 'running' AND j.started_at IS NOT NULL
           THEN (extract(epoch FROM now() - j.started_at) * 1000)::bigint
         ELSE NULL END,
       CASE
         WHEN j.knd = 'stop' OR j.res IN ('failed','expired','not delivered','no response','pending') THEN NULL
         WHEN j.ran_node IS NOT NULL THEN 'node clock'
         WHEN j.ran_arr IS NOT NULL THEN 'ack arrival'
         WHEN j.res = 'running' AND j.started_at IS NOT NULL THEN 'so far'
         ELSE NULL END,
       CASE WHEN j.term THEN NULL ELSE j.nx_cid END
  FROM final j
  JOIN devices d ON d.device_id = j.device_id
  LEFT JOIN actuators a ON a.device_id = j.device_id AND a.port = 'OUT' || j.port
 WHERE j.created_at <= coalesce(p_until, 'infinity'::timestamptz)
 ORDER BY j.created_at DESC, j.cid DESC
 LIMIT greatest(1, least(coalesce(p_limit, 500), 5000));
$fn$;

GRANT EXECUTE ON FUNCTION actuation_history(uuid, integer, timestamptz, timestamptz, integer)
  TO senseable_app, senseable_ro;
COMMENT ON FUNCTION actuation_history(uuid, integer, timestamptz, timestamptz, integer) IS
  'Actuation history with derived result and on-time. SECURITY INVOKER: RLS applies.';
`);
};

export const down = (pgm) => {
  pgm.sql(`
DROP FUNCTION IF EXISTS actuation_history(uuid, integer, timestamptz, timestamptz, integer);
DROP INDEX IF EXISTS ix_commands_actuate_port;
ALTER TABLE commands
  DROP COLUMN IF EXISTS issued_by_name,  DROP COLUMN IF EXISTS issued_by_role,
  DROP COLUMN IF EXISTS issued_via,      DROP COLUMN IF EXISTS started_at,
  DROP COLUMN IF EXISTS ended_at,        DROP COLUMN IF EXISTS node_started_ms,
  DROP COLUMN IF EXISTS node_ended_ms;
`);
};
