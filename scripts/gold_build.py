"""Q5 gold tables: BizData's five certified `_v1` views as Delta tables in dbx_proof.gold (AC-15).

The rows are the Parquet that scripts/bizdata_export.py read as `bizdata-checks` (firm-wide, through BizData's
own row-level security and definer functions). Table and column comments are taken from the view files in
BizData-wt/caller-token/db/views/; Genie reads them. The gold tables carry no row filter here (C18, C20 not
tested) and no service principal has any privilege on the schema.

Numeric columns keep the scale the export used: the declared scale, or for unscaled Postgres numerics the
largest scale seen, capped at 18 places (the export counts the values that cap rounded; the hash on both sides
is taken at that scale).

    uv run python -m scripts.gold_build          # upload, create tables, comment
    uv run python -m scripts.gold_build --check  # row count and sha256 against Postgres, re-read live
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from dbx.rowhash import render, rowset_hash
from dbx.ws import client, sql
from scripts.bizdata_export import read

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "bizdata"
SCHEMA = "dbx_proof.gold"
VOLUME = "/Volumes/dbx_proof/gold/files"
VIEWS = ["engagement_burn_v1", "engagement_financials_v1", "engagement_health_v1", "portfolio_coverage_v1",
         "portfolio_summary_v1"]

TABLE_COMMENTS = {
    "engagement_burn_v1": (
        "BizData certified view engagement_burn_v1 (seed 42, read firm-wide as bizdata-checks). One row per "
        "engagement per calendar month it was contractually live. Everything measurable about the engagement "
        "from its own time entries: cumulative hours, cost and value to date, burn against the hours ceiling, "
        "the trailing 4-week run rate and the projection. Columns ending _ratio run 0 to 1; nothing here is a "
        "percentage."),
    "engagement_financials_v1": (
        "BizData certified view engagement_financials_v1. Every column of engagement_burn_v1 for the same "
        "engagement and month, plus what was invoiced and paid by as_of, unbilled work in progress and the "
        "client's payment days (DSO) against the client's own history."),
    "engagement_health_v1": (
        "BizData certified view engagement_health_v1. One row per engagement per calendar month: the health "
        "score (100 minus weighted risk deductions), its band, movement against the prior month and the "
        "largest risk factor. Components that could not be measured are null, never zero."),
    "portfolio_coverage_v1": (
        "BizData certified view portfolio_coverage_v1. One row per week, firm-wide: how many active "
        "engagements filed any time that week. A week with firm_wide_gap = true is unreadable (fewer than 60% "
        "of active engagements reporting, e.g. an offsite or the tracker down); it is excluded from run rates "
        "and must not be read as zero delivery."),
    "portfolio_summary_v1": (
        "BizData certified view portfolio_summary_v1. One row per calendar month for the portfolio of active "
        "engagements: totals, burn, blended margin (a ratio of sums, not a mean of ratios), mean health score "
        "and movement against the prior month."),
}

COMMON = {
    "engagement_id": "Engagement id.",
    "client_id": "Client id.",
    "period_start": "First day of the calendar month this row measures (the period). Filter on it.",
    "period_end": "Last day of the calendar month this row measures.",
    "as_of": "Date the measurement stands at: period_end, or the engagement's end_date if earlier.",
    "fee_type": "'fixed' (fixed fee) or 'time_and_materials'.",
    "status": "Engagement status: 'active', 'completed' or 'on_hold'.",
    "start_date": "Engagement contract start date.",
    "end_date": "Engagement contract end date.",
    "ceiling_hours": "Contracted hours ceiling.",
    "ceiling_amount": "Contracted fee ceiling (money). For fixed fee, the fee taken as revenue.",
    "hours_to_date": "All hours logged on the engagement up to the end of this period (billable or not).",
    "billable_hours_to_date": "Billable hours (time entries with billable = true) up to the end of this period.",
    "cost_to_date": "Hours times each person's cost rate, to the end of this period (money).",
    "billable_value_to_date": "Billable hours times bill rate, to the end of this period (money).",
    "value_at_rate_card_to_date": "Every hour at bill rate, billable or not, to the end of this period (money).",
    "last_entry_date": "Date of the latest time entry up to this period.",
    "burn_ratio": "hours_to_date / ceiling_hours, 0 to 1 (above 1 when over the ceiling). Times 100 = burn %.",
    "hours_remaining": "ceiling_hours - hours_to_date; negative once the ceiling is passed.",
    "days_remaining": "Days from as_of to end_date, never below 0.",
    "days_since_last_entry": "Days from the last time entry (or start) to as_of.",
    "weekly_run_rate_4wk": "Average hours per week over the trailing four readable, complete, in-contract weeks.",
    "weeks_counted": "Readable weeks behind weekly_run_rate_4wk (fewer than 3 means no projection).",
    "weeks_with_no_hours": "Readable weeks in that window in which this engagement logged nothing.",
    "baseline_weekly_run_rate": "Average weekly hours over the 8 readable weeks before the trailing four.",
    "baseline_weeks_counted": "Weeks behind baseline_weekly_run_rate.",
    "run_rate_vs_baseline_ratio": "(run rate - baseline) / baseline.",
    "projected_total_hours": "hours_to_date plus the run rate over the contract days left.",
    "projected_burn_ratio": "projected_total_hours / ceiling_hours.",
    "projected_overrun_ratio": "Projected hours over the ceiling as a share of the ceiling, 0 if none.",
    "margin_ratio": ("Margin, 0 to 1. Fixed fee: (ceiling_amount - cost_to_date) / ceiling_amount. Time and "
                     "materials: (billable_value_to_date - cost_to_date) / billable_value_to_date. Times 100 = "
                     "margin %."),
    "realisation_ratio": "billable_value_to_date / value_at_rate_card_to_date.",
    "period_hours": "Hours logged in this calendar month only.",
    "people_count": "People who logged time on the engagement in this month.",
    "person_concentration_ratio": "Largest one person's share of the month's hours.",
    "period_entry_count": "Time entries dated in this month.",
    "late_entry_count": "Entries dated in this month but submitted after it closed (UTC).",
    "late_entry_ratio": "late_entry_count / period_entry_count.",
    "projection_confidence": "'high' or 'low'; low when the projection rests on too little data.",
    "confidence_reason": "Why projection_confidence is what it is.",
    "invoiced": "Invoices issued or paid by as_of, total amount (money).",
    "paid": "Invoices paid by as_of, total amount (money).",
    "wip_unbilled": "billable_value_to_date - invoiced; negative when billing ran ahead of delivery.",
    "dso_days": "Client payment days: average days-to-pay of the client's invoices paid in the 90 days to as_of.",
    "dso_baseline_days": "Client's average days-to-pay in the nine months before that.",
    "payment_behaviour_change_ratio": "(dso_days - dso_baseline_days) / dso_baseline_days.",
    "health_score": "Health score 0 to 100: 100 minus the weighted risk deductions of the measured components.",
    "health_band": "Band: green (score 70 and up), amber (40 to under 70), red (under 40).",
    "score_delta_vs_prior_period": "health_score minus the engagement's health_score in the prior month.",
    "top_risk_factor": "Component with the largest deduction, null if none.",
    "components_measured": "Components that could be measured this month.",
    "components_defined": "Components the model defines.",
    "components": "JSON: per component raw_value, risk, weight, weight_normalised, contribution.",
    "scoring_model_version": "Scoring model version.",
    "week_start": "Monday the week starts.",
    "week_end": "Sunday the week ends.",
    "engagements_active": "Active engagements in the week (coverage) or the month (summary).",
    "engagements_reporting": "Active engagements that logged any time in the week.",
    "pct_active_reporting": "engagements_reporting / engagements_active, as a percentage 0 to 100, 1 place.",
    "firm_wide_gap": "True when the week is unreadable firm-wide (under 60% of active engagements reporting).",
    "clients_active": "Clients with an active engagement in the month.",
    "engagements_green": "Active engagements whose health_band is green in the month.",
    "ceiling_hours_total": "Sum of ceiling_hours over active engagements.",
    "hours_to_date_total": "Sum of hours_to_date over active engagements.",
    "ceiling_amount_total": "Sum of ceiling_amount over active engagements (money).",
    "revenue_to_date_total": "Sum of revenue to date: ceiling_amount for fixed fee, billable value for T&M (money).",
    "cost_to_date_total": "Sum of cost_to_date over active engagements (money).",
    "portfolio_burn_ratio": "hours_to_date_total / ceiling_hours_total.",
    "blended_margin_ratio": "(revenue_to_date_total - cost_to_date_total) / revenue_to_date_total.",
    "mean_health_score": "Mean health_score of active engagements in the month.",
    "blended_margin_delta_vs_prior_period": "blended_margin_ratio minus the prior month's.",
    "mean_health_score_delta_vs_prior_period": "mean_health_score minus the prior month's.",
    "hours_to_date_delta_vs_prior_period": "hours_to_date_total minus the prior month's.",
    "engagements_active_delta_vs_prior_period": "engagements_active minus the prior month's.",
}


def manifest() -> dict:
    return {m["name"]: m for m in json.loads((DATA / "manifest.json").read_text())}


def q(s: str) -> str:
    return s.replace("\\", "\\\\").replace("'", "\\'")


def build() -> dict:
    w = client()
    sql(f"create schema if not exists {SCHEMA} comment 'BizData certified views as gold tables for Genie (Q5)'")
    sql(f"create volume if not exists {SCHEMA}.files")
    out = {}
    for v in VIEWS:
        with open(DATA / f"{v}.parquet", "rb") as f:
            w.files.upload(f"{VOLUME}/{v}.parquet", f, overwrite=True)
        sql(f"create or replace table {SCHEMA}.{v} comment '{q(TABLE_COMMENTS[v])}' as "
            f"select * from read_files('{VOLUME}/{v}.parquet', format => 'parquet')")
        cols = [c["name"] for c in manifest()[v]["columns"]]
        for c in cols:
            sql(f"alter table {SCHEMA}.{v} alter column {c} comment '{q(COMMON[c])}'")
        out[v] = {"columns_commented": len(cols)}
    return out


def versions() -> dict:
    return {v: int(sql(f"describe history {SCHEMA}.{v} limit 1")[0][0]) for v in VIEWS}


def dbx_hash(v: str, meta: list[dict]) -> tuple[str, int]:
    types = {r[0]: r[1] for r in sql(f"describe table {SCHEMA}.{v}") if r[0] and not r[0].startswith("#")}
    names = [m["name"] for m in meta]
    rows = sql(f"select {', '.join(names)} from {SCHEMA}.{v}")
    from dbx.rowhash import render_dbx
    return rowset_hash([[render_dbx(val, types[m["name"]], m["scale_used"]) for val, m in zip(r, meta)]
                        for r in rows])


def check() -> dict:
    man = manifest()
    out = {"rule": "spec §4 row-set hash at the export's scale; Postgres re-read live as bizdata-checks",
           "tables": {}, "delta_versions": versions()}
    for v in VIEWS:
        meta = man[v]["columns"]
        _, rows = read(v, "bizdata-checks")
        pg = rowset_hash([[render(x, m["scale_used"]) for x, m in zip(r, meta)] for r in rows])
        db = dbx_hash(v, meta)
        comments = sql(f"select count(*), count(comment) from dbx_proof.information_schema.columns "
                       f"where table_schema = 'gold' and table_name = '{v}'")[0]
        tcomment = sql(f"select comment from dbx_proof.information_schema.tables "
                       f"where table_schema = 'gold' and table_name = '{v}'")[0][0]
        out["tables"][v] = {"postgres_rows": pg[1], "databricks_rows": db[1], "postgres_sha256": pg[0],
                            "databricks_sha256": db[0], "match": pg == db, "manifest_sha256": man[v]["sha256"],
                            "values_rounded_to_18_places_in_export": man[v]["rounded_values"],
                            "columns": int(comments[0]), "columns_with_comment": int(comments[1]),
                            "table_comment": bool(tcomment)}
    out["all_match"] = all(t["match"] for t in out["tables"].values())
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()
    if not args.check:
        print(json.dumps(build(), indent=2))
    res = check()
    (ROOT / "evidence" / "gold-build.json").write_text(json.dumps(res, indent=2) + "\n")
    print(json.dumps({v: {k: t[k] for k in ("postgres_rows", "databricks_rows", "match", "columns_with_comment")}
                      for v, t in res["tables"].items()}, indent=2))
    print("all_match", res["all_match"], res["delta_versions"])


if __name__ == "__main__":
    main()
