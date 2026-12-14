"""Q5: the two Genie spaces the gate runs against (AC-16).

- "dbx-proof gold (tables only)": the five gold tables and nothing else (their Unity Catalog table and column
  comments come with them).
- "dbx-proof gold (finished)": the same tables, one text instruction, sample SQL written from the 10 tuning
  questions only, and two Unity Catalog SQL functions as trusted assets (client payment days and the unreadable
  weeks, as the Q5 draft proposes). Whether Free Edition accepts the functions is recorded.

Both configs are read back from Genie (get_space with the serialized space) and saved with their sha256, which the
pre-registration records before gate run 1. After that neither space is changed. `--check-leak` confirms no gate
question appears in either config.

    uv run python -m scripts.genie_space               # create (or, before any gate run, reconcile) both spaces
    uv run python -m scripts.genie_space --check-leak  # gate questions absent from both saved configs
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from dbx.ws import SqlError, client, sql, warehouse_id

ROOT = Path(__file__).resolve().parent.parent
EV = ROOT / "evidence"
GOLD = "dbx_proof.gold"
TABLES = sorted(f"{GOLD}.{t}" for t in ["engagement_burn_v1", "engagement_financials_v1", "engagement_health_v1",
                                         "portfolio_coverage_v1", "portfolio_summary_v1"])
TITLE_TABLES = "dbx-proof gold (tables only)"
TITLE_FINISHED = "dbx-proof gold (finished)"

FUNCTIONS = {
    f"{GOLD}.client_payment_days": f"""
create or replace function {GOLD}.client_payment_days(p_client_id int, p_period_start string comment 'First day of the month, YYYY-MM-DD')
returns table (client_id int, period_start date, dso_days decimal(38, 16), dso_baseline_days decimal(38, 16))
comment 'Certified client payment days (DSO) as of the end of a calendar month: the client''s average days-to-pay of invoices paid in the 90 days to the month end (engagement_financials_v1.dso_days on the client''s engagements measured at the month end), and the baseline from the nine months before. Never compute from invoices.'
return select p_client_id, cast(p_period_start as date), max(dso_days), max(dso_baseline_days)
       from {GOLD}.engagement_financials_v1
       where client_id = p_client_id and period_start = cast(p_period_start as date) and as_of = period_end""",
    f"{GOLD}.unreadable_weeks": f"""
create or replace function {GOLD}.unreadable_weeks()
returns table (week_start date, week_end date, engagements_active bigint, engagements_reporting bigint,
               pct_active_reporting decimal(38, 1))
comment 'Certified firm-wide coverage gaps: the weeks in which fewer than 60% of active engagements filed any time (portfolio_coverage_v1.firm_wide_gap). Such a week is unreadable, is left out of run rates, and is never zero hours.'
return select week_start, week_end, engagements_active, engagements_reporting, pct_active_reporting
       from {GOLD}.portfolio_coverage_v1 where firm_wide_gap""",
}

INSTRUCTION = """\
These five tables are BizData's certified views (seed 42): monthly data from September 2025 to August 2026, and weekly coverage over the same span.

Periods. A period is a calendar month. In engagement_burn_v1, engagement_financials_v1, engagement_health_v1 and portfolio_summary_v1 the month is period_start, the first day of the month: August 2026 is period_start = DATE'2026-08-01'. Filter on period_start; never derive the month from as_of, last_entry_date or another date. Columns ending _to_date are cumulative to the end of that month; period_hours is that month alone. A change "from last month" is the *_delta_vs_prior_period column on the later month's row.

Ratios. Columns ending _ratio run 0 to 1 (burn_ratio, margin_ratio, portfolio_burn_ratio, blended_margin_ratio, realisation_ratio). Burn % and margin % mean these ratios; show them as percentages to one decimal place (0.6523 is 65.2%). pct_active_reporting is already a percentage.

Scope. Portfolio figures for active engagements (number active, clients active, number green, hours, cost and revenue totals, portfolio burn, blended margin, mean health score and their changes) come from portfolio_summary_v1, which counts only engagements with status = 'active'. Do not recompute them from the engagement tables. Blended margin is a ratio of sums, never an average of margin_ratio. Questions about all engagements, or about one engagement, use engagement_burn_v1 (hours, burn, run rate, margin, people, projection confidence), engagement_financials_v1 (invoiced, paid, unbilled work in progress, client payment days) and engagement_health_v1 (score, band); these hold every engagement live in the month, whatever its status.

Definitions. Billable hours are time entries with billable = true. An engagement is at risk when burn_ratio > 0.70 or margin_ratio < 0.15 (BizData's thresholds burn_pct > 70, margin_pct < 15). Health bands: green 70 and up, amber 40 to under 70, red under 40. Client payment days (DSO) belong to the client: use the table function client_payment_days(client_id, 'YYYY-MM-01'); never compute them from raw columns. Coverage is firm-wide, by week: use unreadable_weeks() for weeks that can't be read; such a week is never reported as zero hours.

Answers. Return only the period the question names: filter weeks, months and function results to it (a question about a week in August 2026 returns only weeks starting in August 2026). State the period and the scope (all engagements, active engagements, one engagement or one client) of every number. If a question needs data these tables don't hold (forecasts, people's pay, periods outside the data), say so instead of approximating."""

# Sample SQL, one per tuning question (evidence/genie-questions-tuning.json), titled with its question.
EXAMPLES = {
    "q05": ("select period_start, mean_health_score from {G}.portfolio_summary_v1 "
            "where period_start = date'2026-08-01'"),
    "q07": ("select period_start, blended_margin_ratio, blended_margin_delta_vs_prior_period "
            "from {G}.portfolio_summary_v1 where period_start = date'2026-08-01'"),
    "q09": ("select engagement_id, period_start, burn_ratio, round(100 * burn_ratio, 1) as burn_pct "
            "from {G}.engagement_burn_v1 where engagement_id = 19 and period_start = date'2026-08-01'"),
    "q15": "select count(*) as unreadable_weeks from {G}.unreadable_weeks()",
    "q16": ("select week_start, week_end, pct_active_reporting from {G}.unreadable_weeks() "
            "where week_start between date'2026-08-01' and date'2026-08-31'"),
    "q17": ("select week_start, engagements_active, engagements_reporting, pct_active_reporting "
            "from {G}.portfolio_coverage_v1 where week_start = date'2026-08-10'"),
    "q23": ("select engagement_id, period_start, people_count from {G}.engagement_burn_v1 "
            "where engagement_id = 20 and period_start = date'2026-08-01'"),
    "q24": ("select engagement_id, period_start, weekly_run_rate_4wk, weeks_counted from {G}.engagement_burn_v1 "
            "where engagement_id = 11 and period_start = date'2026-08-01'"),
    "q25": ("select engagement_id, period_start, fee_type, margin_ratio, round(100 * margin_ratio, 1) as margin_pct "
            "from {G}.engagement_burn_v1 where engagement_id = 5 and period_start = date'2026-08-01'"),
    "q28": "select period_start, clients_active from {G}.portfolio_summary_v1 where period_start = date'2026-08-01'",
}


def hid(name: str) -> str:
    return hashlib.sha256(name.encode()).hexdigest()[:32]


def tuning() -> dict:
    return {q["id"]: q for q in json.loads((EV / "genie-questions-tuning.json").read_text())["questions"]}


def gate() -> list[dict]:
    return json.loads((ROOT / "data" / "genie" / "gate-questions.json").read_text())["questions"]


def make_functions() -> dict:
    out = {}
    for name, ddl in FUNCTIONS.items():
        try:
            sql(ddl.strip())
            out[name] = "created"
        except SqlError as exc:
            out[name] = f"refused: {str(exc)[:300]}"
    return out


def config(finished: bool, functions: list[str]) -> dict:
    cfg: dict = {"version": 2, "data_sources": {"tables": [{"identifier": t} for t in TABLES]}}
    if not finished:
        return cfg
    tq = tuning()
    assert set(EXAMPLES) == set(tq), "sample SQL must come from the tuning questions only"
    examples = [{"id": hid(f"example:{k}"), "question": [tq[k]["question"]],
                 "sql": [EXAMPLES[k].format(G=GOLD)]} for k in EXAMPLES]
    cfg["instructions"] = {
        "text_instructions": [{"id": hid("instruction:1"), "content": [INSTRUCTION]}],
        "example_question_sqls": sorted(examples, key=lambda e: e["id"]),
    }
    if functions:
        cfg["instructions"]["sql_functions"] = sorted(
            ({"id": hid(f"function:{f}"), "identifier": f} for f in functions), key=lambda f: (f["id"], f["identifier"]))
    return cfg


def gate_runs_exist() -> bool:
    return any(EV.glob("genie-gate-*.json")) and any(
        p.name not in ("genie-gate-prereg.json",) for p in EV.glob("genie-gate-*.json"))


def upsert(title: str, cfg: dict) -> tuple[str, str]:
    w = client()
    existing = [s for s in (w.genie.list_spaces().spaces or []) if s.title == title]
    body = json.dumps(cfg)
    if existing:
        sid = existing[0].space_id
        if gate_runs_exist():
            raise SystemExit(f"{title}: a gate run exists; the space must not change")
        w.genie.update_space(sid, serialized_space=body, warehouse_id=warehouse_id())
        return sid, "updated"
    return w.genie.create_space(warehouse_id=warehouse_id(), serialized_space=body, title=title,
                                description="dbx-proof round 4, Q5").space_id, "created"


def saved(sid: str, title: str) -> dict:
    s = client().genie.get_space(sid, include_serialized_space=True)
    ser = s.serialized_space
    return {"space_id": sid, "title": title, "serialized_space": json.loads(ser),
            "serialized_space_sha256": hashlib.sha256(ser.encode()).hexdigest(),
            "update_time": str(s.update_time)}


def check_leak() -> dict:
    texts = {p: (EV / p).read_text().lower() for p in ("genie-space-config.json", "genie-space-config-tables-only.json")}
    hits = []
    for q in gate():
        needles = [q["question"].lower(), q["question"].lower().rstrip("?"), q["certified_sql_gold"].lower()]
        for p, t in texts.items():
            if any(n in t for n in needles):
                hits.append({"question": q["id"], "file": p})
    tq, gq = set(tuning()), {q["id"] for q in gate()}
    return {"gate_questions": len(gq), "tuning_questions": len(tq), "disjoint": not (tq & gq), "leaks": hits,
            "pass": not hits and not (tq & gq)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check-leak", action="store_true")
    args = ap.parse_args()
    if args.check_leak:
        res = check_leak()
        print(json.dumps(res, indent=2))
        raise SystemExit(0 if res["pass"] else 1)
    fns = make_functions()
    ok = [f for f, v in fns.items() if v == "created"]
    out = {"functions": fns}
    sid_t, how_t = upsert(TITLE_TABLES, config(False, []))
    try:
        sid_f, how_f = upsert(TITLE_FINISHED, config(True, ok))
        out["sql_functions_in_space"] = "accepted" if ok else "none created"
    except Exception as exc:
        out["sql_functions_in_space"] = f"refused: {str(exc)[:300]}"
        sid_f, how_f = upsert(TITLE_FINISHED, config(True, []))
    out["spaces"] = {TITLE_TABLES: how_t, TITLE_FINISHED: how_f}
    tables_only, finished = saved(sid_t, TITLE_TABLES), saved(sid_f, TITLE_FINISHED)
    (EV / "genie-space-config-tables-only.json").write_text(json.dumps(tables_only, indent=2) + "\n")
    (EV / "genie-space-config.json").write_text(json.dumps({**finished, "setup": out}, indent=2) + "\n")
    print(json.dumps(out, indent=2))
    print("tables-only", sid_t, tables_only["serialized_space_sha256"])
    print("finished   ", sid_f, finished["serialized_space_sha256"])
    print(json.dumps(check_leak(), indent=2))


if __name__ == "__main__":
    main()
