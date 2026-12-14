# dbx-proof

A one-day, hands-on proof on Databricks Free Edition for three round-4 review questions:

- **Q4, Unity Catalog and the caller check:** BizData's `current_person()` row-level security as Unity Catalog row filters and column masks, with parity against BizData's Postgres per identity, a no-caller check, masks, the agent path and the audit queries.
- **Q3, raas on a Delta Sync index:** raas's 1x MiniLM corpus (existing vectors) in an AI Search Delta Sync index with a query-time `permission_set_id` filter, compared with raas's vector ranker on the same vectors, a leak sweep, and a permission change that needs no sync.
- **Q5, Genie against certified numbers:** BizData's five `_v1` views as gold tables, a Genie space, and a release gate pre-registered under the tag `genie-gate-prereg`.

Everything runs on Free Edition through Databricks CLI profiles in `~/.databrickscfg`; no credential is stored in this repo. Exports go to `data/`, which is not committed. Evidence is in `evidence/`.

## Layout

- `dbx/`: the workspace SQL runner and the row-set hash used on both sides of every parity check.
- `scripts/`: one script per step (`feature_check`, `identities`, `bizdata_export`, `uc_setup`, `raas_export`, `vs_build`, `vs_eval`, `vs_permission_change`, `gold_build`, `gold_precision`, `genie_questions`, `genie_space`, `genie_gate`, `genie_scratch_asks`, `audit_sample`, `secret_scan`).
- `sql/`: the row filter and mask functions, and the audit queries.
- `tests/test_uc_scoping.py`: parity, no caller, masks and the agent path, run against the workspace.

## Running

```bash
uv sync
uv run python -m scripts.feature_check
uv run pytest tests/test_uc_scoping.py -v
```

The tests and scripts need the workspace profiles (`liam-free` and the service-principal profiles written by `scripts/identities.py`) and, for parity, BizData's local Postgres with the `bizdata_dbx` database.

Each part, in the order the run used:

```bash
# Q4
uv run python -m scripts.bizdata_export
uv run python -m scripts.uc_setup
uv run pytest tests/test_uc_scoping.py -v
uv run python -m scripts.uc_claims
uv run python -m scripts.audit_sample
uv run python -m scripts.uc_setup --revoke-strays    # grants outside the expected set (added after review)
uv run python -m scripts.uc_setup --partner-history

# Q3 (raas's database read-only; the index syncs remotely)
uv run python -m scripts.raas_export
uv run python -m scripts.vs_build --wait 30
uv run python -m scripts.vs_eval
uv run python -m scripts.vs_permission_change
uv run python -m scripts.vs_build --probe-c9
# vs_permission_change leaves dbx_proof.raas in its post-test state: restore the pre-test Delta versions
# before re-running vs_eval, or it overwrites the recall and leak evidence.

# Q5
uv run python -m scripts.gold_build --check
uv run python -m scripts.gold_precision            # AC-15 under spec §4's uncapped numeric encoding
uv run python -m scripts.genie_questions --check
uv run python -m scripts.genie_space
uv run python -m scripts.genie_space --check-leak
uv run python -m scripts.genie_gate --prereg   # then commit, tag genie-gate-prereg, push the tag
uv run python -m scripts.genie_gate --run tables-only
uv run python -m scripts.genie_gate --run finished
uv run python -m scripts.genie_gate --benchmark
uv run python -m scripts.genie_gate --benchmark-details
uv run python -m scripts.genie_scratch_asks        # every pre-tag message, matched against the gate questions

uv run python -m scripts.secret_scan --repo
```

## Results

| Part | Result |
|---|---|
| Q4 parity | 21 of 21 identity and table pairs equal to BizData's Postgres (row-set sha256) |
| Q4 no caller, masks | 0 rows from all 7 tables with the statement succeeding; 0 mask mismatches |
| Q4 grants | the partner held leftover step-0 grants on `probe`, which let it read the C4 unfiltered copy (40,000 rows) from 11:03 to 12:11 MST; revoked, and `--check` now requires the exact expected grant set |
| Q4 claims | a view keeps the filter; nested filters refused at attach; the draft's `getTable` audit query finds no warehouse reads |
| Q3 recall@8 | index 50/74 (paraphrase 14/20) = exact search; raas's vector ranker 42/74 (9/20) on the same vectors |
| Q3 leaks, short results | 0, 0 |
| Q3 permission change | membership: no sync, results change at once; document ACL: one 53 s sync, vectors identical |
| Q5 gold | 5 of 5 equal to Postgres at 18 places; under spec §4's uncapped encoding 2 of 5 (3,535 values differ by at most 5e-19) |
| Q5 gate (tag `genie-gate-prereg`) | tables only 18/20 with 3 wrong-scope answers: fail; finished 19/20 with 0: pass (18/20 if the tuned-on q14 counts as failed, still a pass); Genie's benchmark 19/20, same verdicts |

The full write-up is `mj-followup/results/databricks-r4.md` in Liam's notes; it is not part of this repo.
