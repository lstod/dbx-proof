"""Every message sent to a dbx-proof Genie space before the genie-gate-prereg tag, read back from the Genie API
and matched against the 20 gate questions (read-only; writes evidence/genie-scratch-asks.json).

evidence/genie-space-bisect.json is a hand-written summary of the bisect; this is the per-message record. Each
message is classed: "tuning" (the text of one of the 10 tuning questions, allowed before the tag), "gate" (the
text of a gate question, which the pre-registration forbids), "gate variant" (not a tuning question, and close to
a gate question: difflib ratio >= 0.6, e.g. the same question for another month) or "other".

    uv run python -m scripts.genie_scratch_asks
"""

from __future__ import annotations

import difflib
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from dbx.ws import client

ROOT = Path(__file__).resolve().parent.parent
CLOSE = 0.6


def norm(s: str) -> str:
    return " ".join(s.lower().split())


def tag_time() -> datetime:
    t = subprocess.run(["git", "log", "-1", "--format=%cI", "genie-gate-prereg"], cwd=ROOT, capture_output=True,
                       text=True, check=True).stdout.strip()
    return datetime.fromisoformat(t).astimezone(timezone.utc)


def pages(fn, field: str, *args):
    token = None
    while True:
        r = fn(*args, page_size=100, page_token=token)
        yield from getattr(r, field) or []
        token = r.next_page_token
        if not token:
            return


def main() -> None:
    w = client()
    gate = json.loads((ROOT / "evidence" / "genie-gate-prereg.json").read_text())["questions"]
    tuning = {norm(q["question"]) for q in
              json.loads((ROOT / "evidence" / "genie-questions-tuning.json").read_text())["questions"]}
    exact_gate = {norm(q["question"]): q["id"] for q in gate}
    cutoff = tag_time()
    out = {"tag_commit_time_utc": cutoff.isoformat(), "close_ratio": CLOSE, "spaces": [], "touching_gate": []}
    for s in w.genie.list_spaces().spaces or []:
        if not s.title.startswith("dbx-proof"):
            continue
        msgs = []
        convs = list(pages(lambda sid, **kw: w.genie.list_conversations(sid, include_all=True, **kw),
                           "conversations", s.space_id))
        for c in convs:
            for m in pages(w.genie.list_conversation_messages, "messages", s.space_id, c.conversation_id):
                at = datetime.fromtimestamp(m.created_timestamp / 1000, timezone.utc)
                if at >= cutoff:
                    continue
                best = max(gate, key=lambda q: difflib.SequenceMatcher(None, norm(q["question"]),
                                                                        norm(m.content or "")).ratio())
                ratio = difflib.SequenceMatcher(None, norm(best["question"]), norm(m.content or "")).ratio()
                text = norm(m.content or "")
                kind = ("gate" if text in exact_gate else "tuning" if text in tuning
                        else "gate variant" if ratio >= CLOSE else "other")
                rec = {"at": at.isoformat(timespec="seconds"), "question": m.content,
                       "status": m.status.value if m.status else None, "class": kind,
                       "closest_gate": best["id"], "ratio": round(ratio, 3)}
                msgs.append(rec)
                if kind in ("gate", "gate variant"):
                    out["touching_gate"].append({"space": s.title, **rec})
        out["spaces"].append({"title": s.title, "space_id": s.space_id, "conversations": len(convs),
                              "messages_before_tag": sorted(msgs, key=lambda r: r["at"])})
    out["gate_questions_touched"] = sorted({t["closest_gate"] for t in out["touching_gate"]})
    out["counts"] = {}
    for s in out["spaces"]:
        for r in s["messages_before_tag"]:
            out["counts"][r["class"]] = out["counts"].get(r["class"], 0) + 1
    (ROOT / "evidence" / "genie-scratch-asks.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps({"touching_gate": out["touching_gate"], "counts": out["counts"],
                      "messages_before_tag": {s["title"]: len(s["messages_before_tag"]) for s in out["spaces"]}},
                     indent=2))


if __name__ == "__main__":
    main()
