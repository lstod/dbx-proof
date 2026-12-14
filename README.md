# dbx-proof

A one-day, hands-on proof on Databricks Free Edition for three round-4 review questions:

- **Q4, Unity Catalog and the caller check:** BizData's `current_person()` row-level security as Unity Catalog row filters and column masks, with parity against BizData's Postgres per identity, a no-caller check, masks, the agent path and the audit queries.
- **Q3, raas on a Delta Sync index:** raas's 1x MiniLM corpus (existing vectors) in an AI Search Delta Sync index with a query-time `permission_set_id` filter, compared with raas's vector ranker on the same vectors, a leak sweep, and a permission change that needs no sync.
- **Q5, Genie against certified numbers:** BizData's five `_v1` views as gold tables, a Genie space, and a release gate pre-registered under the tag `genie-gate-prereg`.

Everything runs on Free Edition through Databricks CLI profiles in `~/.databrickscfg`; no credential is stored in this repo. Exports go to `data/`, which is not committed. Evidence is in `evidence/`.

## Layout

- `dbx/`: the workspace SQL runner and the row-set hash used on both sides of every parity check.
- `scripts/`: one script per step (`feature_check`, `identities`, `bizdata_export`, `uc_setup`, `raas_export`, `vs_build`, `vs_eval`, `vs_permission_change`, `gold_build`, `genie_questions`, `genie_space`, `genie_gate`, `audit_sample`, `secret_scan`).
- `sql/`: the row filter and mask functions, and the audit queries.
- `tests/test_uc_scoping.py`: parity, no caller, masks and the agent path, run against the workspace.

## Running

```bash
uv sync
uv run python -m scripts.feature_check
uv run pytest tests/test_uc_scoping.py -v
```

The tests and scripts need the workspace profiles (`liam-free` and the service-principal profiles written by `scripts/identities.py`) and, for parity, BizData's local Postgres with the `bizdata_dbx` database.
