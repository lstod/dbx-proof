"""Q5: the Genie release gate (AC-17, AC-18), plus a tuning mode and the benchmark comparison.

Gate runs (`--run tables-only`, `--run finished`) read everything from evidence/genie-gate-prereg.json, refuse
to start unless the tag genie-gate-prereg is on the remote, the prereg file is unchanged since the tag, the target
space's config hashes to the pre-registered sha256 and the run's evidence file doesn't exist yet. Each of the 20
gate questions is asked 3 times, each ask in a new conversation. An ask passes when Genie's result table contains
the certified value and none of the question's decoys (rule in the prereg); a question passes when all 3 asks
pass; the gate passes with at least 18 of 20 and 0 wrong-period-or-scope asks. The gold tables' Delta versions
are read before and after.

`--tuning` asks the 10 tuning questions once each on the finished space, to shape it; never used after the tag.
`--benchmark` (after both gate runs) copies the finished config into a third space with the 20 gate questions as
benchmarks, runs Genie's built-in evaluation and reports its score beside the script's.

    uv run python -m scripts.genie_gate --tuning
    uv run python -m scripts.genie_gate --prereg       # write evidence/genie-gate-prereg.json once
    uv run python -m scripts.genie_gate --run tables-only
    uv run python -m scripts.genie_gate --run finished
    uv run python -m scripts.genie_gate --benchmark
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from dbx.ws import client
from scripts.genie_questions import matches
from scripts.gold_build import versions

ROOT = Path(__file__).resolve().parent.parent
EV = ROOT / "evidence"
PREREG = EV / "genie-gate-prereg.json"
ASKS = 3
WORKERS = 3
TITLE_BENCH = "dbx-proof gold (finished + gate benchmarks)"


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def ask(space_id: str, text: str) -> dict:
    """One question in a new conversation: Genie's SQL, its result table and any text, or the failure."""
    w = client()
    out: dict = {"asked_at": now()}
    t0 = time.monotonic()
    # Only a request that never created a message is retried; a message Genie answered or failed is the ask.
    for attempt in range(6):
        try:
            started = w.genie.start_conversation(space_id, text).response
            break
        except Exception as exc:
            msg = str(exc)
            out.setdefault("send_retries", []).append(msg[:200])
            if attempt == 5:
                out.update(status="NOT_SENT", error=msg[:400], seconds=round(time.monotonic() - t0, 1))
                return out
            time.sleep(min(60, 5 * 2 ** attempt))
    conv, mid = started.conversation_id, started.message_id
    delay, deadline = 2, time.monotonic() + 600
    while True:
        try:
            m = w.genie.get_message(space_id, conv, mid)
            if m.status and m.status.value in ("COMPLETED", "FAILED", "CANCELLED"):
                break
        except Exception as exc:
            out.setdefault("poll_errors", []).append(str(exc)[:200])
        if time.monotonic() > deadline:
            out.update(status="TIMEOUT", conversation_id=conv, message_id=mid,
                       seconds=round(time.monotonic() - t0, 1))
            return out
        time.sleep(delay)
        delay = min(10, delay + 1)
    out.update(status=m.status.value if m.status else None, conversation_id=m.conversation_id,
               message_id=m.message_id, seconds=round(time.monotonic() - t0, 1))
    if m.error:
        out["error"] = json.dumps(m.error.as_dict())[:600]
    texts, query = [], None
    for a in m.attachments or []:
        if a.text and a.text.content:
            texts.append(a.text.content[:1500])
        if a.query and query is None:
            query = a
    out["text"] = texts
    if query is None:
        out["sql"] = None
        return out
    out["sql"] = query.query.query
    out["query_description"] = query.query.description
    try:
        r = w.genie.get_message_attachment_query_result(space_id, m.conversation_id, m.message_id,
                                                        query.attachment_id)
        sr = r.statement_response
        cols = [c.name for c in (sr.manifest.schema.columns or [])] if sr and sr.manifest else []
        rows = (sr.result.data_array or []) if sr and sr.result else []
        out["columns"], out["rows"], out["row_count"] = cols, rows[:200], len(rows)
    except Exception as exc:
        out["result_error"] = str(exc)[:400]
    return out


def verdict(q: dict, a: dict) -> dict:
    """The pre-registered rule for one ask."""
    rows, kind, cert = a.get("rows") or [], q["kind"], q["certified_value"]
    if a.get("status") != "COMPLETED" or not rows:
        return {"pass": False, "certified_found": False, "decoys_found": [], "reason": "no result table"}
    if kind == "id":
        scope_rows = rows[:1]
        cells = [(i, v) for r in scope_rows for i, v in enumerate(r)]
        found = any(matches(kind, v, cert) for _, v in cells)
        decoy_cells = cells
    else:
        found_cols = sorted({i for r in rows for i, v in enumerate(r) if matches(kind, v, cert)})
        found = bool(found_cols)
        metric_cols = found_cols or list(range(len(rows[0])))
        decoy_cells = [(i, r[i]) for r in rows for i in metric_cols if i < len(r)]
    decoys = sorted({d["value"] for d in q["decoys"] for _, v in decoy_cells if matches(kind, v, d["value"])})
    return {"pass": found and not decoys, "certified_found": found, "decoys_found": decoys,
            "reason": "pass" if found and not decoys else ("wrong period or scope" if decoys else "certified value absent")}


def run_questions(space_id: str, questions: list[dict], asks: int) -> list[dict]:
    jobs = [(q, k) for k in range(1, asks + 1) for q in questions]
    with ThreadPoolExecutor(WORKERS) as ex:
        answers = list(ex.map(lambda j: ask(space_id, j[0]["question"]), jobs))
    by_q = {q["id"]: {"id": q["id"], "question": q["question"], "kind": q["kind"],
                      "certified_value": q["certified_value"], "decoys": [d["value"] for d in q["decoys"]],
                      "asks": []} for q in questions}
    for (q, k), a in zip(jobs, answers):
        by_q[q["id"]]["asks"].append({"ask": k, **a, "verdict": verdict(q, a)})
    out = []
    for q in questions:
        e = by_q[q["id"]]
        e["asks"].sort(key=lambda x: x["ask"])
        e["passed"] = len(e["asks"]) == asks and all(x["verdict"]["pass"] for x in e["asks"])
        e["ask1_passed"] = e["asks"][0]["verdict"]["pass"]
        e["wrong_period_or_scope_asks"] = sum(1 for x in e["asks"] if x["verdict"]["decoys_found"])
        e["incomplete_asks"] = sum(1 for x in e["asks"] if x.get("status") != "COMPLETED")
        out.append(e)
    return out


def space_sha(space_id: str) -> str:
    s = client().genie.get_space(space_id, include_serialized_space=True)
    return hashlib.sha256(s.serialized_space.encode()).hexdigest()


def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()


def preflight(run: str, prereg: dict) -> dict:
    out_path = EV / f"genie-gate-{run}.json"
    if out_path.exists():
        raise SystemExit(f"{out_path.name} exists: each gate run runs once")
    remote = git("ls-remote", "--tags", "origin", "genie-gate-prereg")
    if not remote:
        raise SystemExit("tag genie-gate-prereg is not on the remote")
    if git("diff", "genie-gate-prereg", "--", "evidence/genie-gate-prereg.json"):
        raise SystemExit("prereg changed since the tag")
    sp = prereg["spaces"][run]
    sha = space_sha(sp["space_id"])
    if sha != sp["serialized_space_sha256"]:
        raise SystemExit(f"{run} space config changed: {sha}")
    return {"tag": "genie-gate-prereg", "tag_commit": git("rev-list", "-n", "1", "genie-gate-prereg"),
            "tag_commit_time": git("log", "-1", "--format=%cI", "genie-gate-prereg"),
            "remote_tag_ref": remote.split()[0], "space_sha256_at_start": sha}


def gate_run(run: str) -> None:
    prereg = json.loads(PREREG.read_text())
    pre = preflight(run, prereg)
    space_id = prereg["spaces"][run]["space_id"]
    before = versions()
    started = now()
    results = run_questions(space_id, prereg["questions"], ASKS)
    after = versions()
    score = sum(r["passed"] for r in results)
    wrong = sum(r["wrong_period_or_scope_asks"] for r in results)
    out = {"run": run, "space_id": space_id, "preflight": pre, "started_at": started, "finished_at": now(),
           "gold_versions_before": before, "gold_versions_after": after, "gold_unchanged": before == after,
           "space_sha256_at_end": space_sha(space_id),
           "score": score, "of": len(results), "ask1_score": sum(r["ask1_passed"] for r in results),
           "wrong_period_or_scope": wrong, "incomplete_asks": sum(r["incomplete_asks"] for r in results),
           "passed": score >= prereg["pass_rule"]["min_questions"] and wrong == 0,
           "questions": results}
    (EV / f"genie-gate-{run}.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps({k: out[k] for k in ("run", "score", "of", "ask1_score", "wrong_period_or_scope",
                                          "incomplete_asks", "passed", "gold_unchanged")}, indent=2))
    for r in results:
        print(r["id"], "PASS" if r["passed"] else "fail", [x["verdict"]["reason"] for x in r["asks"]])


def tuning_run() -> None:
    cfg = json.loads((EV / "genie-space-config.json").read_text())
    qs = json.loads((EV / "genie-questions-tuning.json").read_text())["questions"]
    n = len(list(EV.glob("genie-tuning-run-*.json"))) + 1
    results = run_questions(cfg["space_id"], qs, 1)
    out = {"mode": "tuning", "space_id": cfg["space_id"], "space_sha256": space_sha(cfg["space_id"]),
           "at": now(), "score": sum(r["passed"] for r in results), "of": len(results), "questions": results}
    (EV / f"genie-tuning-run-{n}.json").write_text(json.dumps(out, indent=2) + "\n")
    print("tuning run", n, out["score"], "/", out["of"])
    for r in results:
        a = r["asks"][0]
        print(r["id"], r["certified_value"], a["verdict"]["reason"], a.get("sql"), (a.get("rows") or [])[:3])


def write_prereg() -> None:
    if PREREG.exists():
        raise SystemExit("the pre-registration exists and is never rewritten")
    from scripts.genie_questions import COMPARISON_RULE
    gate = json.loads((ROOT / "data" / "genie" / "gate-questions.json").read_text())
    spaces = {"tables-only": json.loads((EV / "genie-space-config-tables-only.json").read_text()),
              "finished": json.loads((EV / "genie-space-config.json").read_text())}
    for run, s in spaces.items():
        if space_sha(s["space_id"]) != s["serialized_space_sha256"]:
            raise SystemExit(f"{run}: live config differs from the saved one")
    tuning_runs = []
    for p in sorted(EV.glob("genie-tuning-run-*.json")):
        t = json.loads(p.read_text())
        tuning_runs.append({"file": p.name, "space_sha256": t["space_sha256"], "score": t["score"], "of": t["of"]})
    questions = [{**q, "certified_value_sha256": hashlib.sha256(q["certified_value"].encode()).hexdigest()}
                 for q in gate["questions"]]
    out = {
        "registered_at": now(),
        "trigger": ("The gate runs on every change to the space (instructions, sample SQL, functions, tables), to "
                    "the gold tables' definitions or data, or to a metric, and before every publish; the published "
                    "version is recorded with its gate result. In this proof: two runs, tables-only then finished, "
                    "each once; any retry is reported as a separate run."),
        "questions": questions,
        "questions_block_sha256": gate["sha256"],
        "split": {"seed": gate["seed"], "rule": gate["split_rule"], "tuning_ids": sorted(
            q["id"] for q in json.loads((EV / "genie-questions-tuning.json").read_text())["questions"])},
        "certified_by": gate["certified_by"],
        "comparison_rule": {
            "per_kind": COMPARISON_RULE,
            "certified_value": "matched in any cell of Genie's result table (for kind id: the first row only)",
            "metric_column_decoy_rule": ("decoys are matched only in the answer's metric column(s): the result "
                                         "columns in which the certified value was found, or every column if it "
                                         "was found nowhere; for kind id, the first row only"),
            "decoys": ("the same metric for another period or another scope, computed on Postgres; any decoy equal "
                       "to the certified value under the per-kind rule was dropped before registration"),
            "ask_passes": "status COMPLETED, a non-empty result table, the certified value found and no decoy found",
            "wrong_period_or_scope": "an ask whose result contains a decoy, even if it also contains the certified value",
            "not_an_answer": "a FAILED, CANCELLED, TIMEOUT or NOT_SENT message, or one without a result table, fails",
            "residual": "an open-ended filter that returns the right metric for a period no decoy covers is an "
                        "ordinary fail, not a wrong-period-or-scope answer",
        },
        "pass_rule": {"asks_per_question": ASKS, "question_passes": "all 3 asks pass",
                      "min_questions": 18, "of": len(questions), "max_wrong_period_or_scope": 0,
                      "ask1_score": "reported beside the score, not part of the rule"},
        "spaces": {run: {"space_id": s["space_id"], "title": s["title"],
                         "serialized_space_sha256": s["serialized_space_sha256"]} for run, s in spaces.items()},
        "gold_delta_versions": versions(),
        "tuning_runs_before_registration": tuning_runs,
        "benchmarks": ("after both gate runs, a third space gets the finished config plus these 20 questions as "
                       "benchmarks (certified SQL as the answer); Genie's evaluation score is reported beside the "
                       "script's and is not the gate"),
    }
    PREREG.write_text(json.dumps(out, indent=2) + "\n")
    print("prereg written", len(questions), "questions", out["spaces"], out["gold_delta_versions"])


def benchmark() -> None:
    for run in ("tables-only", "finished"):
        if not (EV / f"genie-gate-{run}.json").exists():
            raise SystemExit("benchmarks run only after both gate runs")
    w = client()
    prereg = json.loads(PREREG.read_text())
    fin = json.loads((EV / "genie-space-config.json").read_text())["serialized_space"]
    fin["benchmarks"] = {"questions": sorted(
        ({"id": hashlib.sha256(f"bench:{q['id']}".encode()).hexdigest()[:32], "question": [q["question"]],
          "answer": [{"format": "SQL", "content": [q["certified_sql_gold"]]}]} for q in prereg["questions"]),
        key=lambda b: b["id"])}
    from dbx.ws import warehouse_id
    existing = [s for s in (w.genie.list_spaces().spaces or []) if s.title == TITLE_BENCH]
    sid = existing[0].space_id if existing else w.genie.create_space(
        warehouse_id=warehouse_id(), serialized_space=json.dumps(fin), title=TITLE_BENCH,
        description="dbx-proof: finished config plus the gate questions as benchmarks").space_id
    out: dict = {"space_id": sid, "created_at": now()}
    try:
        r = w.genie.genie_create_eval_run(sid)
        run_id = r.eval_run_id
        out["eval_run_id"] = run_id
        deadline = time.monotonic() + 1800
        while True:
            r = w.genie.genie_get_eval_run(sid, run_id)
            st = str(r.eval_run_status.value if hasattr(r.eval_run_status, "value") else r.eval_run_status)
            if st in ("DONE", "EVALUATION_CANCELLED", "EVALUATION_TIMEOUT") or time.monotonic() > deadline:
                break
            time.sleep(15)
        out["eval_run"] = r.as_dict()
        res = w.genie.genie_list_eval_results(sid, run_id)
        out["results"] = res.as_dict()
    except Exception as exc:
        out["error"] = f"{type(exc).__name__}: {str(exc)[:500]}"
    (EV / "genie-benchmark.json").write_text(json.dumps(out, indent=2, default=str) + "\n")
    print(json.dumps({k: v for k, v in out.items() if k != "results"}, indent=2, default=str)[:3000])


def benchmark_details() -> None:
    """Per-question assessments of the evaluation run already in evidence/genie-benchmark.json (no new run)."""
    w = client()
    path = EV / "genie-benchmark.json"
    b = json.loads(path.read_text())
    prereg = {q["question"]: q["id"] for q in json.loads(PREREG.read_text())["questions"]}
    script = {q["id"]: q["passed"] for q in json.loads((EV / "genie-gate-finished.json").read_text())["questions"]}
    details = []
    for item in b["results"]["eval_results"]:
        d = w.genie.genie_get_eval_result_details(b["space_id"], b["eval_run_id"], item["result_id"]).as_dict()
        qid = prereg.get(item["question"])
        details.append({"id": qid, "question": item["question"], "script_finished_run_passed": script.get(qid),
                        "details": d})
    b["details"] = sorted(details, key=lambda x: x["id"] or "")
    path.write_text(json.dumps(b, indent=2, default=str) + "\n")
    for x in b["details"]:
        d = x["details"]
        print(x["id"], x["script_finished_run_passed"], d.get("assessment"), json.dumps(d.get("assessment_reasons"))[:200])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", choices=["tables-only", "finished"])
    ap.add_argument("--tuning", action="store_true")
    ap.add_argument("--benchmark", action="store_true")
    ap.add_argument("--prereg", action="store_true")
    ap.add_argument("--benchmark-details", action="store_true")
    args = ap.parse_args()
    if args.benchmark_details:
        benchmark_details()
    elif args.prereg:
        write_prereg()
    elif args.tuning:
        tuning_run()
    elif args.benchmark:
        benchmark()
    elif args.run:
        gate_run(args.run)
    else:
        ap.error("choose --run, --tuning or --benchmark")


if __name__ == "__main__":
    main()
