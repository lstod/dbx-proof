# History rewrite, 2026-12-14

Before this repository was made public, its history was rewritten once to make two changes:
- Five lines that hard-coded a local home directory now resolve the sibling checkouts relative to the script: `Path(__file__).resolve().parents[2].joinpath(...)`. They are in `scripts/bizdata_export.py`, `scripts/raas_export.py`, `scripts/vs_eval.py`, `scripts/vs_permission_change.py` and `tests/conftest.py`.
- A `Co-authored-by: Grok Build` trailer was removed from the commit messages. The agent harness had appended it, and no author or committer changed.

Nothing else changed. Every commit keeps its author, committer and dates. The diff between each old commit and its new one is those path lines only, or nothing for the two commits before the paths were added. The annotated tag `genie-gate-prereg` was rewritten with its original tagger and tagger date (2026-12-14 11:34:48 -0700). It points at the rewritten pre-registration commit.

`evidence/genie-gate-tables-only.json` and `evidence/genie-gate-finished.json` record the pre-registration preflight as it ran, with the old commit `0101524` and tag object `ecccfa4`. Use this table to map them:

| Old | New | Commit |
|---|---|---|
| `e535885` | `43099fa` | Review fixes |
| `915aaa0` | `1d7ac1e` | README |
| `c2b9ead` | `6024ace` | Q4 audit sample |
| `be376ef` | `821f0dc` | Q5 benchmark |
| `8aa1233` | `3274af8` | Q5 gate runs |
| `0101524` | `5565dac` | Q5 spaces and the pre-registered gate (tagged) |
| `e7e534e` | `24c57d9` | Q5 certified questions |
| `b2c3606` | `e913849` | Q5 gold tables |
| `7a36d79` | `207121a` | Q4 view, nested filters, filter cost |
| `84f838b` | `e271554` | Q3 permission change |
| `d1bec7e` | `2c6f153` | Q3 Delta Sync index |
| `8214028` | `748fb4e` | Q4 row filters and masks |
| `3c969ca` | `962806d` | Row-set hash and secret scan |
| `f3d7ca3` | `1a1e731` | Scaffold and feature check |
| tag object `ecccfa4` | tag object `b14b251` | `genie-gate-prereg` |

To check a pair from a copy of the old history, run `git diff <old> <new>`. It shows only the path lines.
