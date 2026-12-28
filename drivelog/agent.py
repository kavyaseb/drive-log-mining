"""Ask questions about the driving data in plain English; Claude answers by writing SQL.

    drivelog ask "how many hard brakes happened above 60 mph?"

How it works:
  * The model sees a compact schema card: only the Silver and Gold tables (events,
    vehicle_state_10hz, routes, signal_stats), their units, the allowed event types,
    a small vocabulary for fuzzy words ("near miss", "dangerous braking"), and four
    worked examples. Raw Bronze is left out on purpose: as-of joins over 2,000 raw
    files are slow (see reports/scaling.md), and the aligned tables answer the same
    questions.
  * It has one tool, run_sql. Every query goes through sqlguard.Sandbox: a locked
    in-memory copy of those tables, one SELECT only, allowed tables only, a row
    limit and a timeout. If a query fails, the error goes back to the model, which
    may fix it once.
  * The answer comes back with the SQL, the rows, and the tokens, cost and latency.

The model client is injected, so tests and the offline eval use a stub and need no
network. With credentials, anthropic.Anthropic() is used.
"""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from .sqlguard import GuardError, Sandbox

DEFAULT_MODEL = "claude-opus-5-6"
# $ per million tokens: input, output. Cache writes cost 1.25x input, cache reads 0.1x.
PRICES = {
    "claude-opus-5-6": (4.00, 20.00),
    "claude-sonnet-5-6": (2.00, 10.00),
    "claude-haiku-5-5": (0.10, 0.50),
}
# Server-side refusal fallbacks exist for the Opus and Sonnet models, not for Haiku.
SERVER_FALLBACK = {"claude-opus-5-6", "claude-sonnet-5-6"}
FALLBACK_BETA = "server-side-fallback-2026-07-01"
MAX_TURNS = 5          # model calls per question
MAX_SQL_ERRORS = 2     # the first failure is fed back; a second ends the attempt
ROWS_TO_MODEL = 40     # rows shown to the model per result (all rows are kept for scoring)
CANT_TELL = "Can't tell from this data"

SCHEMA_CARD = """\
You answer questions about real driving data (the comma2k19 dataset: 33.8 hours of mostly
California highway driving by two cars, a 2016 Honda Civic and a 2017 Toyota RAV4, in
2018) by querying a DuckDB database with the run_sql tool.

TABLES (DuckDB SQL; these four tables are the only ones that exist)

events: one row per driving event found by rule-based detectors (505 rows).
  event_id VARCHAR          stable id
  event_type VARCHAR        one of: hard_brake, moderate_brake, lane_change, swerve, cut_in, tailgating
  route_id VARCHAR          '<dongle>|<YYYY-MM-DD--HH-MM-SS>' (the drive and its local start time)
  segment_num SMALLINT      minute of the drive (0 = first minute)
  vehicle VARCHAR           honda_civic | toyota_rav4
  t_start, t_end DOUBLE     seconds on the car's log clock (only comparable within one route)
  duration_s DOUBLE         seconds
  severity DOUBLE           per type: hard/moderate_brake = peak deceleration m/s^2 (positive);
                            lane_change = peak yaw deviation deg/s; swerve = peak steering rate
                            deg/s; cut_in = drop in distance to the car ahead, m;
                            tailgating = 1 / min headway (1/s), higher = closer
  speed_mph DOUBLE          max speed during the event, mph
  min_accel DOUBLE          most negative acceleration during the event, m/s^2 (braking < 0)
  max_steer_rate DOUBLE     peak |steering rate|, deg/s
  min_lead_dist DOUBLE      closest distance to the car ahead, m (NULL = no car ahead)
  min_headway_s DOUBLE      smallest time gap to the car ahead, s (distance / our speed)
  detector_version VARCHAR

vehicle_state_10hz: every sensor aligned on one 10 Hz grid, one row per 0.1 s (1.2M rows).
  route_id VARCHAR, segment_num SMALLINT, t DOUBLE (log-clock seconds)
  speed_mps DOUBLE          m/s (mph = speed_mps * 2.236936)
  accel_mps2 DOUBLE         longitudinal acceleration from wheel speed, m/s^2 (braking < 0)
  imu_ax, imu_ay DOUBLE     IMU acceleration, forward and lateral, m/s^2 (has a mounting offset)
  steering_deg DOUBLE       steering wheel angle, degrees, left positive
  steering_rate_dps DOUBLE  deg/s
  yaw_rate_dps DOUBLE       how fast the car turns, deg/s, left positive
  lead_dist_m DOUBLE        distance to the car ahead from radar, m (NULL = none detected)
  lead_rel_speed DOUBLE     car ahead's speed minus ours, m/s (negative = closing in)
  lead_track DOUBLE         radar track id of the car ahead
  speed_age_ms, steer_age_ms, imu_age_ms, gyro_age_ms, lead_age_ms DOUBLE
                            how stale each value is, ms
  It has no vehicle column: join routes USING (route_id).
  Hours of driving = count(*) / 36000.0.

routes: one row per drive (178 rows).
  route_id VARCHAR, dongle_id VARCHAR, vehicle VARCHAR (honda_civic | toyota_rav4),
  radar_addr_min, radar_addr_max INTEGER, segments BIGINT (one-minute segments in the drive)

signal_stats: one row per raw sensor signal per segment (data-quality facts).
  segment_id VARCHAR ('<route_id>/<segment_num>'), route_id VARCHAR, segment_num INTEGER,
  signal VARCHAR (e.g. 'CAN/speed', 'CAN/radar', 'IMU/accelerometer', 'GNSS/raw_gnss_qcom'),
  n_rows BIGINT, width INTEGER, t_start, t_end DOUBLE, rate_hz DOUBLE (median sample rate),
  max_gap_s DOUBLE (longest gap between samples), nan_frac DOUBLE

VOCABULARY (use these meanings unless the question says otherwise)
  "hard brake", "dangerous braking", "emergency stop" -> event_type = 'hard_brake'
  "braking event", "any braking"       -> event_type IN ('hard_brake', 'moderate_brake')
  "near miss"                          -> event_type IN ('cut_in', 'tailgating') AND min_headway_s < 1.0
  "close call with the car ahead"      -> same as near miss
  "erratic steering", "jerked the wheel" -> event_type = 'swerve'
  "on the highway", "at highway speed" -> speed_mph >= 55 (for events) or speed_mps * 2.236936 >= 55
  "the Honda" / "the Civic"            -> vehicle = 'honda_civic'; "the Toyota" / "the RAV4" -> 'toyota_rav4'
  date of a drive: CAST(strptime(split_part(route_id, '|', 2), '%Y-%m-%d--%H-%M-%S') AS DATE)
  hour of day: hour(strptime(split_part(route_id, '|', 2), '%Y-%m-%d--%H-%M-%S'))

WHAT THIS DATA CANNOT TELL YOU
  No video, weather, road names, GPS place names, driver identity, other cars' types,
  crashes or injuries, or anything after 2018. Events are what simple rules flagged, not
  confirmed by a person. If a question needs something the tables don't have, do not
  call run_sql: answer starting with "Can't tell from this data:" and say what is missing.

EXAMPLES
Q: How many hard brakes did the Toyota have?
SQL: SELECT count(*) AS hard_brakes FROM events WHERE event_type = 'hard_brake' AND vehicle = 'toyota_rav4'

Q: Which drive had the most lane changes?
SQL: SELECT route_id, count(*) AS lane_changes FROM events WHERE event_type = 'lane_change'
     GROUP BY route_id ORDER BY lane_changes DESC LIMIT 1

Q: How many hours did each car drive above 60 mph?
SQL: SELECT r.vehicle, round(count(*) / 36000.0, 2) AS hours FROM vehicle_state_10hz v
     JOIN routes r USING (route_id) WHERE v.speed_mps * 2.236936 > 60 GROUP BY r.vehicle ORDER BY r.vehicle

Q: What colour was the car that cut in?
A: Can't tell from this data: there is no video, so the other car's colour is unknown.

HOW TO ANSWER
  * Call run_sql with one DuckDB SELECT. Return only the columns the question needs, with
    clear aliases. Don't add LIMIT unless the question asks for a top-N.
  * Set final to true on the query whose result answers the question, and false on any query
    that only explores or adds context.
  * If the query errors, read the error, fix the query and try once more.
  * Then answer in one to three plain sentences with the key numbers and units.
"""

RUN_SQL_TOOL = {
    "name": "run_sql",
    "description": ("Run one read-only DuckDB SELECT over the events, vehicle_state_10hz, routes and "
                    "signal_stats tables. Returns columns and rows as JSON, or an error message."),
    "input_schema": {
        "type": "object",
        "properties": {
            "sql": {"type": "string", "description": "A single SELECT statement."},
            "final": {"type": "boolean", "description": ("true if this query's result is the answer to the "
                                                         "question; false for a query that only explores or adds context.")},
        },
        "required": ["sql", "final"],
        "additionalProperties": False,
    },
    "strict": True,
}


@dataclass
class AgentResult:
    question: str
    model: str
    effort: str
    answer: str = ""
    sql: str | None = None          # last query that ran successfully
    columns: list = field(default_factory=list)
    rows: list = field(default_factory=list)
    status: str = "error"           # answered | cant_tell | no_sql | refused | error
    error: str = ""
    sql_attempts: list = field(default_factory=list)  # every query tried, with its outcome
    model_calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    cost_usd: float = 0.0
    latency_s: float = 0.0

    def to_json(self) -> dict:
        d = asdict(self)
        d["rows"] = [list(r) for r in self.rows]
        return d


def cost(model: str, inp: int, out: int, cache_read: int = 0, cache_write: int = 0) -> float:
    pin, pout = PRICES.get(model, PRICES[DEFAULT_MODEL])
    return (inp * pin + cache_write * pin * 1.25 + cache_read * pin * 0.1 + out * pout) / 1e6


def request_kwargs(model: str, effort: str, messages: list) -> dict:
    kw = {
        "model": model,
        "max_tokens": 16000,
        # stable prefix first, so the schema card is cached across questions
        "system": [{"type": "text", "text": SCHEMA_CARD, "cache_control": {"type": "ephemeral"}}],
        "tools": [RUN_SQL_TOOL],
        "tool_choice": {"type": "auto"},  # forcing a tool is a 400 on these models; the prompt steers
        "output_config": {"effort": effort},
        "messages": messages,
    }
    if model in SERVER_FALLBACK:
        kw["betas"] = [FALLBACK_BETA]
        kw["fallbacks"] = "default"
    return kw


def _usage(res: AgentResult, resp) -> None:
    u = getattr(resp, "usage", None)
    if u is None:
        return
    res.input_tokens += getattr(u, "input_tokens", 0) or 0
    res.output_tokens += getattr(u, "output_tokens", 0) or 0
    res.cache_read_tokens += getattr(u, "cache_read_input_tokens", 0) or 0
    res.cache_write_tokens += getattr(u, "cache_creation_input_tokens", 0) or 0


def _result_text(qr) -> str:
    shown = qr.rows[:ROWS_TO_MODEL]
    payload = {"columns": qr.columns, "rows": [[_jsonable(v) for v in r] for r in shown],
               "row_count": len(qr.rows) if not qr.truncated else f"more than {len(qr.rows)}"}
    if len(qr.rows) > len(shown):
        payload["note"] = f"showing the first {len(shown)} rows"
    return json.dumps(payload, default=str)


def _jsonable(v):
    if isinstance(v, float):
        return round(v, 4)
    return v if isinstance(v, (int, str, bool, type(None))) else str(v)


def ask(question: str, sandbox: Sandbox, client=None, model: str = DEFAULT_MODEL, effort: str = "low",
        log_path: Path | None = None) -> AgentResult:
    """Answer one question. client: anything with .beta.messages.create(**kwargs)."""
    if client is None:
        import anthropic
        client = anthropic.Anthropic()
    res = AgentResult(question, model, effort)
    messages: list = [{"role": "user", "content": question}]
    t0 = time.perf_counter()
    sql_errors = schema_retries = 0
    try:
        while res.model_calls < MAX_TURNS:
            resp = client.beta.messages.create(**request_kwargs(model, effort, messages))
            res.model_calls += 1
            _usage(res, resp)
            stop = resp.stop_reason
            if stop == "refusal":
                res.status, res.error = "refused", str(getattr(resp, "stop_details", "") or "refused")
                break
            if stop == "schema_enforcement_failed":
                schema_retries += 1  # discard it, run none of its calls; resending can succeed
                if schema_retries > 1:
                    res.error = "tool input never matched the schema"
                    break
                continue
            if stop == "max_tokens":
                res.error = "ran out of output tokens"
                break
            if stop == "tool_use":
                messages.append({"role": "assistant", "content": resp.content})
                results = []
                for block in resp.content:
                    if getattr(block, "type", None) != "tool_use":
                        continue
                    sql = (block.input or {}).get("sql", "") if block.name == "run_sql" else ""
                    final = (block.input or {}).get("final")
                    try:
                        if block.name != "run_sql":
                            raise GuardError(f"unknown tool {block.name}")
                        qr = sandbox.run(sql)
                        # the answer is the last query marked final, else the last that ran
                        if final is not False or not any(a.get("final") for a in res.sql_attempts):
                            res.sql, res.columns, res.rows = sql, qr.columns, qr.rows
                        res.sql_attempts.append({"sql": sql, "ok": True, "final": final, "rows": len(qr.rows),
                                                 "ms": round(qr.ms, 1)})
                        results.append({"type": "tool_result", "tool_use_id": block.id, "content": _result_text(qr)})
                    except GuardError as e:
                        sql_errors += 1
                        res.sql_attempts.append({"sql": sql, "ok": False, "final": final, "error": str(e)})
                        results.append({"type": "tool_result", "tool_use_id": block.id,
                                        "content": f"Error: {e}", "is_error": True})
                messages.append({"role": "user", "content": results})
                if sql_errors >= MAX_SQL_ERRORS and res.sql is None:
                    res.error = res.sql_attempts[-1].get("error", "SQL failed")
                    break
                continue
            # end_turn (or anything else that carries text)
            res.answer = "\n".join(b.text for b in resp.content if getattr(b, "type", None) == "text").strip()
            if res.sql is not None:
                res.status = "answered"
            elif res.answer.lower().startswith(CANT_TELL.lower()):
                res.status = "cant_tell"
            else:
                res.status = "no_sql"
            break
        else:
            res.error = f"no answer after {MAX_TURNS} model calls"
    except Exception as e:  # API errors are reported, not raised, so an eval run continues
        res.status, res.error = "error", f"{type(e).__name__}: {e}"[:500]
    res.latency_s = round(time.perf_counter() - t0, 3)
    res.cost_usd = round(cost(model, res.input_tokens, res.output_tokens, res.cache_read_tokens,
                              res.cache_write_tokens), 6)
    if log_path is not None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with open(log_path, "a") as fh:
            fh.write(json.dumps({k: v for k, v in res.to_json().items() if k != "rows"}, default=str) + "\n")
    return res
