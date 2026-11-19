// 1730000000030_actuation_ran_fix.js
// Fixes the "Ran" (on-time) column of the actuation history (migration 029).
//
// A HELD run (dur=0) is ended by whatever command next turns the output off.
// 029 fell back to ACK-ARRIVAL wall-clock times when the node clock was not on
// BOTH ends — but for a hold that fallback measures the gap to the next
// command, not real on-time. When that next command carries no node timestamp
// (e.g. one issued through a stale deployment, or lost), the gap can be tens of
// seconds of idle time and was shown as the run duration (the "18.2 s" bug).
//
// Now: on-time comes from the node clock on both ends whenever available (the
// accurate case, unchanged); ack-arrival is used only for a command's OWN
// terminal ack or for a TIMED run (bounded by its requested duration); a held
// run ended only by inferring a later command shows no number instead of a
// wrong one. Nothing else changes. CREATE OR REPLACE only — no data touched.
// Run on the cloud database FIRST, then the on-site one.
export const up = (pgm) => {
  pgm.sql(`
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
         -- Node clock on BOTH ends: the true on-time (offset cancels), always trusted.
         WHEN j.ran_node IS NOT NULL THEN j.ran_node
         -- Ack-arrival is trusted ONLY when this command's own terminal ack ended
         -- it (its node reported stopped/completed) or it was a TIMED run (the
         -- number is bounded by the requested duration). For a HELD run ended
         -- only by inferring "the next command", ack arrival is the wall-clock
         -- gap to that command — which can be idle time between unrelated
         -- commands (e.g. a later stop with no node timestamp). Show no number
         -- rather than a wrong one.
         WHEN j.ran_arr IS NOT NULL AND (j.term OR coalesce(j.req_ms, 0) > 0) THEN j.ran_arr
         WHEN j.res = 'running' AND j.started_at IS NOT NULL
           THEN (extract(epoch FROM now() - j.started_at) * 1000)::bigint
         ELSE NULL END,
       CASE
         WHEN j.knd = 'stop' OR j.res IN ('failed','expired','not delivered','no response','pending') THEN NULL
         WHEN j.ran_node IS NOT NULL THEN 'node clock'
         WHEN j.ran_arr IS NOT NULL AND (j.term OR coalesce(j.req_ms, 0) > 0) THEN 'ack arrival'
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
