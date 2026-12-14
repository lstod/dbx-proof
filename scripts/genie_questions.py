"""Q5: 30 questions a finance lead would ask, each with a certified answer (AC-16, AC-17).

Every question has a certified SQL query, written so it runs unchanged on BizData's Postgres views and on the
gold tables. The certified answer is that query's result on Postgres, read as `bizdata-checks` (firm-wide, through
BizData's own scoping and definer functions); `--check` re-runs each query on the gold tables and requires the
same answer. Each question also carries decoys: the same metric for another period (usually July 2026) or another
scope (all engagements instead of active ones, a mean of ratios instead of the blended ratio). A decoy equal to the
certified value under the comparison rule is dropped.

The split is a seeded random shuffle (seed 20261214) into 10 tuning and 20 gate questions, made here, before any
Genie run. Tuning questions shape the space's instructions and sample SQL; gate questions are never shown to it.

    uv run python -m scripts.genie_questions          # compute answers, split, write files
    uv run python -m scripts.genie_questions --check  # also run every certified query on the gold tables
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
from decimal import Decimal
from pathlib import Path

import psycopg

from dbx.ws import sql
from scripts.bizdata_export import READ_DSN, token

ROOT = Path(__file__).resolve().parent.parent
OUT_TUNING = ROOT / "evidence" / "genie-questions-tuning.json"
OUT_GATE = ROOT / "data" / "genie" / "gate-questions.json"
SEED = 20261214
AUG, JUL = "date '2026-08-01'", "date '2026-07-01'"
T = ["engagement_burn_v1", "engagement_financials_v1", "engagement_health_v1", "portfolio_coverage_v1",
     "portfolio_summary_v1"]

# kind -> comparison (COMPARISON_RULE): counts and ids exact; money and hours to the cent; ratios to 0.1
# percentage point whether Genie shows 0.6523 or 65.2; tolerances are half a unit, so the rounding mode Genie
# uses never decides a match.
Q = [
    ("q01", "How many engagements were active in August 2026?", "count",
     "select engagements_active from {portfolio_summary_v1} where period_start = {AUG}",
     [("July 2026", "select engagements_active from {portfolio_summary_v1} where period_start = {JUL}"),
      ("all engagements live in August, any status",
       "select count(*) from {engagement_burn_v1} where period_start = {AUG}")]),
    ("q02", "What was the portfolio burn in August 2026?", "ratio",
     "select portfolio_burn_ratio from {portfolio_summary_v1} where period_start = {AUG}",
     [("July 2026", "select portfolio_burn_ratio from {portfolio_summary_v1} where period_start = {JUL}"),
      ("all engagements, any status",
       "select sum(hours_to_date) / sum(ceiling_hours) from {engagement_burn_v1} where period_start = {AUG}")]),
    ("q03", "What was the blended margin across active engagements in August 2026?", "ratio",
     "select blended_margin_ratio from {portfolio_summary_v1} where period_start = {AUG}",
     [("July 2026", "select blended_margin_ratio from {portfolio_summary_v1} where period_start = {JUL}"),
      ("mean of engagement margins instead of the blended ratio",
       "select avg(margin_ratio) from {engagement_burn_v1} where period_start = {AUG} and status = 'active'")]),
    ("q04", "How many hours had been logged to date across active engagements by the end of August 2026?", "hours",
     "select hours_to_date_total from {portfolio_summary_v1} where period_start = {AUG}",
     [("July 2026", "select hours_to_date_total from {portfolio_summary_v1} where period_start = {JUL}"),
      ("all engagements, any status",
       "select sum(hours_to_date) from {engagement_burn_v1} where period_start = {AUG}")]),
    ("q05", "What was the mean health score of active engagements in August 2026?", "score",
     "select mean_health_score from {portfolio_summary_v1} where period_start = {AUG}",
     [("July 2026", "select mean_health_score from {portfolio_summary_v1} where period_start = {JUL}"),
      ("all engagements, any status",
       "select avg(health_score) from {engagement_health_v1} where period_start = {AUG}")]),
    ("q06", "How many active engagements were in the green health band in August 2026?", "count",
     "select engagements_green from {portfolio_summary_v1} where period_start = {AUG}",
     [("July 2026", "select engagements_green from {portfolio_summary_v1} where period_start = {JUL}"),
      ("all engagements, any status",
       "select sum(case when health_band = 'green' then 1 else 0 end) from {engagement_health_v1} "
       "where period_start = {AUG}")]),
    ("q07", "How much did blended margin change from July to August 2026?", "ratio",
     "select blended_margin_delta_vs_prior_period from {portfolio_summary_v1} where period_start = {AUG}",
     [("June to July 2026",
       "select blended_margin_delta_vs_prior_period from {portfolio_summary_v1} where period_start = {JUL}")]),
    ("q08", "Which engagement had the highest burn in August 2026?", "id",
     "select engagement_id from {engagement_burn_v1} where period_start = {AUG} "
     "order by burn_ratio desc, engagement_id limit 1",
     [("July 2026", "select engagement_id from {engagement_burn_v1} where period_start = {JUL} "
       "order by burn_ratio desc, engagement_id limit 1")]),
    ("q09", "What was engagement 19's burn in August 2026?", "ratio",
     "select burn_ratio from {engagement_burn_v1} where engagement_id = 19 and period_start = {AUG}",
     [("July 2026", "select burn_ratio from {engagement_burn_v1} where engagement_id = 19 and period_start = {JUL}")]),
    ("q10", "How many engagements were over 70% burn in August 2026?", "count",
     "select count(*) from {engagement_burn_v1} where period_start = {AUG} and burn_ratio > 0.7",
     [("July 2026", "select count(*) from {engagement_burn_v1} where period_start = {JUL} and burn_ratio > 0.7"),
      ("active engagements only",
       "select count(*) from {engagement_burn_v1} where period_start = {AUG} and burn_ratio > 0.7 "
       "and status = 'active'")]),
    ("q11", "How many engagements were at risk in August 2026, meaning burn over 70% or margin under 15%?", "count",
     "select count(*) from {engagement_burn_v1} where period_start = {AUG} "
     "and (burn_ratio > 0.7 or margin_ratio < 0.15)",
     [("July 2026", "select count(*) from {engagement_burn_v1} where period_start = {JUL} "
       "and (burn_ratio > 0.7 or margin_ratio < 0.15)")]),
    ("q12", "How much had been invoiced to date on engagement 13 by the end of August 2026?", "money",
     "select invoiced from {engagement_financials_v1} where engagement_id = 13 and period_start = {AUG}",
     [("July 2026",
       "select invoiced from {engagement_financials_v1} where engagement_id = 13 and period_start = {JUL}")]),
    ("q13", "What was the total unbilled work in progress across all engagements at the end of August 2026?",
     "money",
     "select sum(wip_unbilled) from {engagement_financials_v1} where period_start = {AUG}",
     [("July 2026", "select sum(wip_unbilled) from {engagement_financials_v1} where period_start = {JUL}"),
      ("active engagements only", "select sum(wip_unbilled) from {engagement_financials_v1} "
       "where period_start = {AUG} and status = 'active'")]),
    ("q14", "What were client 4's payment days (DSO) as of the end of August 2026?", "days",
     "select max(dso_days) from {engagement_financials_v1} where client_id = 4 and period_start = {AUG}",
     [("July 2026",
       "select max(dso_days) from {engagement_financials_v1} where client_id = 4 and period_start = {JUL}"),
      ("the client's baseline instead of current",
       "select max(dso_baseline_days) from {engagement_financials_v1} where client_id = 4 "
       "and period_start = {AUG}")]),
    ("q15", "How many weeks were unreadable firm-wide across the whole data?", "count",
     "select count(*) from {portfolio_coverage_v1} where firm_wide_gap",
     []),
    ("q16", "Which week in August 2026 was unreadable firm-wide?", "date",
     "select week_start from {portfolio_coverage_v1} where firm_wide_gap "
     "and week_start between {AUG} and date '2026-08-31'",
     [("the other unreadable week, outside August",
       "select week_start from {portfolio_coverage_v1} where firm_wide_gap and week_start < {AUG}")]),
    ("q17", "What percentage of active engagements reported time in the week starting 10 August 2026?", "pct",
     "select pct_active_reporting from {portfolio_coverage_v1} where week_start = date '2026-08-10'",
     [("the week before", "select pct_active_reporting from {portfolio_coverage_v1} "
       "where week_start = date '2026-08-03'"),
      ("the week after", "select pct_active_reporting from {portfolio_coverage_v1} "
       "where week_start = date '2026-08-17'")]),
    ("q18", "How many engagements were in the amber health band in August 2026?", "count",
     "select count(*) from {engagement_health_v1} where period_start = {AUG} and health_band = 'amber'",
     [("July 2026", "select count(*) from {engagement_health_v1} where period_start = {JUL} "
       "and health_band = 'amber'")]),
    ("q19", "Which engagement had the lowest health score in August 2026?", "id",
     "select engagement_id from {engagement_health_v1} where period_start = {AUG} "
     "order by health_score, engagement_id limit 1",
     [("July 2026", "select engagement_id from {engagement_health_v1} where period_start = {JUL} "
       "order by health_score, engagement_id limit 1")]),
    ("q20", "What was engagement 20's health score in August 2026?", "score",
     "select health_score from {engagement_health_v1} where engagement_id = 20 and period_start = {AUG}",
     [("July 2026",
       "select health_score from {engagement_health_v1} where engagement_id = 20 and period_start = {JUL}")]),
    ("q21", "What was the total cost to date across active engagements at the end of August 2026?", "money",
     "select cost_to_date_total from {portfolio_summary_v1} where period_start = {AUG}",
     [("July 2026", "select cost_to_date_total from {portfolio_summary_v1} where period_start = {JUL}"),
      ("all engagements, any status",
       "select sum(cost_to_date) from {engagement_burn_v1} where period_start = {AUG}")]),
    ("q22", "What was the total revenue to date across active engagements in August 2026?", "money",
     "select revenue_to_date_total from {portfolio_summary_v1} where period_start = {AUG}",
     [("July 2026", "select revenue_to_date_total from {portfolio_summary_v1} where period_start = {JUL}")]),
    ("q23", "How many people logged time on engagement 20 in August 2026?", "count",
     "select people_count from {engagement_burn_v1} where engagement_id = 20 and period_start = {AUG}",
     [("July 2026",
       "select people_count from {engagement_burn_v1} where engagement_id = 20 and period_start = {JUL}")]),
    ("q24", "What was engagement 11's weekly run rate in August 2026?", "hours",
     "select weekly_run_rate_4wk from {engagement_burn_v1} where engagement_id = 11 and period_start = {AUG}",
     [("July 2026", "select weekly_run_rate_4wk from {engagement_burn_v1} "
       "where engagement_id = 11 and period_start = {JUL}"),
      ("the baseline run rate instead", "select baseline_weekly_run_rate from {engagement_burn_v1} "
       "where engagement_id = 11 and period_start = {AUG}")]),
    ("q25", "What was engagement 5's margin in August 2026?", "ratio",
     "select margin_ratio from {engagement_burn_v1} where engagement_id = 5 and period_start = {AUG}",
     [("July 2026",
       "select margin_ratio from {engagement_burn_v1} where engagement_id = 5 and period_start = {JUL}")]),
    ("q26", "How many engagements had low projection confidence in August 2026?", "count",
     "select count(*) from {engagement_burn_v1} where period_start = {AUG} and projection_confidence = 'low'",
     [("July 2026", "select count(*) from {engagement_burn_v1} where period_start = {JUL} "
       "and projection_confidence = 'low'")]),
    ("q27", "How much had clients paid to date across all engagements by the end of August 2026?", "money",
     "select sum(paid) from {engagement_financials_v1} where period_start = {AUG}",
     [("July 2026", "select sum(paid) from {engagement_financials_v1} where period_start = {JUL}"),
      ("active engagements only",
       "select sum(paid) from {engagement_financials_v1} where period_start = {AUG} and status = 'active'")]),
    ("q28", "How many clients had an active engagement in August 2026?", "count",
     "select clients_active from {portfolio_summary_v1} where period_start = {AUG}",
     [("July 2026", "select clients_active from {portfolio_summary_v1} where period_start = {JUL}"),
      ("clients with any engagement live in August, any status",
       "select count(distinct client_id) from {engagement_burn_v1} where period_start = {AUG}")]),
    ("q29", "How many hours were logged across all engagements during August 2026?", "hours",
     "select sum(period_hours) from {engagement_burn_v1} where period_start = {AUG}",
     [("July 2026", "select sum(period_hours) from {engagement_burn_v1} where period_start = {JUL}"),
      ("cumulative hours to date instead of the month",
       "select sum(hours_to_date) from {engagement_burn_v1} where period_start = {AUG}")]),
    ("q30", "How much did the mean health score of active engagements change from July to August 2026?", "score",
     "select mean_health_score_delta_vs_prior_period from {portfolio_summary_v1} where period_start = {AUG}",
     [("June to July 2026", "select mean_health_score_delta_vs_prior_period from {portfolio_summary_v1} "
       "where period_start = {JUL}")]),
]

COMPARISON_RULE = {
    "count": "exact integer",
    "id": "exact integer, read from the first row of the result only (certified value and decoys alike)",
    "money": "to the cent: |x - c| <= 0.005",
    "hours": "to 0.01 hour: |x - c| <= 0.005",
    "ratio": ("to 0.1 percentage point: |x - c| <= 0.0005, or, if the answer is a percentage, "
              "|x - 100*c| <= 0.05"),
    "pct": "the value is already 0-100: |x - c| <= 0.05, or |100*x - c| <= 0.05",
    "days": "to 0.1 day: |x - c| <= 0.05",
    "score": "to 0.1 point: |x - c| <= 0.05",
    "date": "the cell's text starts with the certified ISO date (YYYY-MM-DD)",
    "cells": ("a cell counts only if its whole text parses as a number (commas removed); dates and labels "
              "never match a numeric value"),
}


def render_sql(s: str, gold: bool) -> str:
    names = {t: (f"dbx_proof.gold.{t}" if gold else t) for t in T}
    return s.format(AUG=AUG, JUL=JUL, **names)


def scalar(v):
    if isinstance(v, Decimal):
        return str(v)
    if v is None:
        return None
    return str(v)


def pg_answers(queries: list[str]) -> list[list]:
    with psycopg.connect(READ_DSN) as conn:
        with conn.transaction():
            conn.execute("select set_config('app.caller_token', %s, true)", (token("bizdata-checks"),))
            out = []
            for q in queries:
                out.append([scalar(r[0]) for r in conn.execute(q).fetchall()])
            return out


def as_num(s: str) -> Decimal | None:
    try:
        return Decimal(str(s).replace(",", ""))
    except Exception:
        return None


def matches(kind: str, cell, cert: str) -> bool:
    """One result cell against one certified value under the pre-registered rule."""
    if cell is None or cert is None:
        return False
    if kind == "date":
        return str(cell).startswith(cert[:10])
    x, c = as_num(cell), as_num(cert)
    if x is None or c is None:
        return False
    if kind in ("count", "id"):
        return x == c
    half_cent, half_tenth = Decimal("0.005"), Decimal("0.05")
    if kind in ("money", "hours"):
        return abs(x - c) <= half_cent
    if kind in ("days", "score"):
        return abs(x - c) <= half_tenth
    if kind == "ratio":
        return abs(x - c) <= Decimal("0.0005") or abs(x - 100 * c) <= half_tenth
    if kind == "pct":
        return abs(x - c) <= half_tenth or abs(100 * x - c) <= half_tenth
    raise ValueError(kind)


def build() -> list[dict]:
    certs = pg_answers([render_sql(q[3], False) for q in Q])
    decoy_vals = pg_answers([render_sql(d[1], False) for q in Q for d in q[4]])
    out, i = [], 0
    for (qid, text, kind, csql, decoys), cert in zip(Q, certs):
        assert len(cert) == 1 and cert[0] is not None, (qid, cert)
        ds = []
        for label, dsql in decoys:
            vals = decoy_vals[i]
            i += 1
            for v in vals:
                if v is None:
                    continue
                ds.append({"label": label, "value": v, "sql": render_sql(dsql, True),
                           "dropped_equal_to_certified": matches(kind, v, cert[0])})
        out.append({"id": qid, "question": text, "kind": kind, "certified_value": cert[0],
                    "certified_sql_postgres": render_sql(csql, False), "certified_sql_gold": render_sql(csql, True),
                    "decoys": [d for d in ds if not d["dropped_equal_to_certified"]],
                    "decoys_dropped": [d for d in ds if d["dropped_equal_to_certified"]]})
    for qid in ("q08", "q19"):
        q = next(x for x in out if x["id"] == qid)
        tie = pg_answers([q["certified_sql_postgres"].replace(" limit 1", " limit 2").replace(
            "select engagement_id", "select " + ("burn_ratio" if qid == "q08" else "health_score"))])[0]
        assert tie[0] != tie[1], (qid, tie)
    return out


def split(qs: list[dict]) -> tuple[list[dict], list[dict]]:
    ids = sorted(q["id"] for q in qs)
    random.Random(SEED).shuffle(ids)
    tuning = set(ids[:10])
    return [q for q in qs if q["id"] in tuning], [q for q in qs if q["id"] not in tuning]


def block_sha(qs: list[dict]) -> str:
    return hashlib.sha256(json.dumps(qs, sort_keys=True).encode()).hexdigest()


def gold_check(qs: list[dict]) -> dict:
    bad = []
    for q in qs:
        rows = sql(q["certified_sql_gold"])
        if len(rows) != 1 or not matches(q["kind"], rows[0][0], q["certified_value"]):
            bad.append({"id": q["id"], "gold": rows})
    return {"checked": len(qs), "mismatches": bad}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()
    qs = build()
    tuning, gate = split(qs)
    meta = {"seed": SEED, "split_rule": "sorted ids shuffled with random.Random(seed); first 10 are tuning",
            "certified_by": "certified_sql_postgres on bizdata_dbx (seed 42) as bizdata-checks",
            "comparison_rule": COMPARISON_RULE}
    OUT_GATE.parent.mkdir(parents=True, exist_ok=True)
    OUT_TUNING.write_text(json.dumps({**meta, "questions": tuning, "sha256": block_sha(tuning)}, indent=2) + "\n")
    OUT_GATE.write_text(json.dumps({**meta, "questions": gate, "sha256": block_sha(gate)}, indent=2) + "\n")
    print("tuning", [q["id"] for q in tuning])
    print("gate  ", [q["id"] for q in gate])
    for q in qs:
        print(q["id"], q["kind"], q["certified_value"], [d["value"] for d in q["decoys"]],
              "dropped", [d["value"] for d in q["decoys_dropped"]])
    if args.check:
        res = gold_check(qs)
        print("gold check", json.dumps(res))
        assert not res["mismatches"]


if __name__ == "__main__":
    main()
