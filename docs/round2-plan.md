# publish-barrier: plan, round 2

Round 1 (PLAN.md, REPORT.md, commit 5c798cf) answered yes for one table with
fixture gates. Read both before starting. This round turns the spike into
something a real pipeline could use: real gate artifacts bound to the staged
snapshot, recovery that survives retention, and more than one table.

Keep everything that passes today passing. Extend the existing code; do not
rewrite it from scratch.

## Environment

Same as PLAN.md: Lakekeeper v0.15.1 at `http://127.0.0.1:28181/catalog`, silo
(S3) at `http://127.0.0.1:29000`, compose project `pubbar`. Go 1.26 on PATH.
`uv` runs the Python tooling.

## Step 1. Error classification (small)

Round 1 found that EOF and client deadline come back as plain `*url.Error`,
and only 5xx match `rest.ErrCommitStateUnknown`. iceberg-go v0.8.0 also has
`table.ErrCommitRejected` (REST 400/401/403/404 wrap it; added by
apache/iceberg-go#2341). Switch `mayHaveCommitted` (or its equivalent) to:
`ErrCommitFailed` = conflict, reload and decide; `ErrCommitRejected` = nothing
was written, stop with `error`; anything else = maybe committed, reconcile from
catalog state. Add a test per class (409, a 4xx injected at the proxy, 504,
EOF, deadline). Check `ErrCommitRejected`'s exact name and wrapping in the
v0.8.0 source and cite file:line.

The upstream draft in `drafts/` is dropped: #2341 already covers the useful
part. Delete `drafts/iceberg-go-commit-state-unknown.md` and replace the
REPORT.md link with one sentence saying so.

## Step 2. Real gates, bound to the staged snapshot

Replace the JSON fixtures as the main path (keep them for the fast unit
tests).

- An exporter (`cmd/export` or a reader flag) writes the rows of the staged
  snapshot (by snapshot ID, not by branch name) to a Parquet file, plus a
  manifest: table, run_id, staged snapshot ID, row count, sha256 of the file.
- dataprof gate: a small Python script under `gates/` run with
  `uv run --with dataprof==0.15.1` profiles that Parquet file and applies a
  quality check with explicit rules (row count, null rate on a key column,
  something that the "bad batch" fixture violates). Use dataprof's own gate
  API (`QualityCheck`, `QualityGateResult`, `combine_verdicts`; read the
  installed package's docstrings and the docs at docs/python/README.md of
  https://github.com/AndreaBozzo/dataprof only if the docstrings are not
  enough). Save dataprof's own gate result JSON, unmodified.
- dbt gate: a tiny dbt-duckdb project under `gates/dbt/` that reads the same
  Parquet file and runs a couple of tests (not_null, unique, one accepted
  range). Run it with uv (`uv run --python 3.13 --with dbt-duckdb==<pin>`);
  pin the version you used. Keep dbt's own `run_results.json`, unmodified.
- A gate receipt: one JSON file per run that names the staged snapshot ID,
  the Parquet sha256 and both artifact paths with their sha256. The publisher
  must refuse (new outcome `gate_unbound`, distinct exit code) when the
  receipt's snapshot ID is not the snapshot it is about to publish, or a hash
  does not match. Scenario S7 shows: a pass receipt from another run's
  snapshot is refused; a tampered artifact is refused; a real failing
  dataprof result and a real failing dbt test each stop the publish; a real
  pass publishes. The reader decides every verdict, as in round 1.
- Record the receipt in the publish commit itself (snapshot summary of the
  staged snapshot is already immutable; decide whether a table property or a
  summary field is the right place and say why), so the catalog alone says
  which gate evidence a visible snapshot was published on.

## Step 3. Retention

Round 1's recovery reads stage refs and main's snapshot log. Real tables
expire snapshots and drop refs.

- Show what breaks: a scenario that publishes, then removes the stage ref
  and/or expires old snapshots (iceberg-go has `ExpireSnapshots` with
  `WithRetainLast`/`WithOlderThan`, and `RemoveSnapshotRef`), then replays a
  recovery (lost ack, crash-restart, older run arriving late). Which outcomes
  turn wrong (a second advance, `superseded` with the wrong `ever_on_main`,
  an older batch winning)?
- Then fix it with the smallest durable record you can justify, written in
  the same catalog commit as the main move (for example a bounded publish log
  in a table property, or summary fields carried forward). Show the same
  scenarios pass after expiry with the fix and fail without it (a control,
  like S5).
- State the retention rule a user must follow, in one or two sentences: what
  can be expired, what must be kept and for how long relative to the retry
  window.

## Step 4. Multi-table publish

iceberg-go v0.8.0 has `catalog.NewMultiTableTransaction`
(catalog/multi_table_transaction.go) and Lakekeeper serves the REST
`/transactions/commit` endpoint. Check whether the multi-table path lets you
send your own requirements per table (`AssertRefSnapshotID` on each main);
if only through `table.Transaction`, check whether those requirements stay
pinned or get rebased (round 1 found `ReplaceBranch` keeps the pin,
`SetProperties` rebases). If neither works, call the REST endpoint through
iceberg-go's lower layers and say what was missing from the public API.

- Two tables, `demo.orders` and `demo.order_lines`, staged per run; one
  publish moves both mains or neither.
- S8 scenarios: both publish together; the requirement on the second table
  fails (another writer moved it) and neither main moves; lost ack and
  crash-restart recover with one advance on each table; an older run cannot
  overtake on either table. A reader that reads both tables must never see
  table 1 at run N and table 2 at run N-1 after a publish returned. Add a
  control showing the guard matters (for example two single-table commits
  instead of one multi-table commit, with a failure injected between them).

## Deliverables

- Updated code, tests, README.md (the answer in three lines, how to run, the
  retention rule).
- REPORT-2.md: what changed and why; scenario table S7/S8 plus the retention
  scenarios, each with expected, observed reader output, pass/fail; control
  table; deviations from this plan with the evidence. Keep REPORT.md as round
  1's record, except the draft link from step 1.
- evidence/round2/: final test log, reader outputs, one real dataprof gate
  result and one real dbt run_results.json (pass and fail each).
- A short section "Is this more than a spike?" in REPORT-2.md: what a user
  would still need before running it in a real pipeline (auth, other
  catalogs, configuration, packaging), and what is genuinely new compared to
  what exists (look at what iceberg-go, Lakekeeper, Nessie-style branching
  and WAP (write-audit-publish) docs already offer; cite sources). Honest,
  not promotional: the owner will decide from it whether to make the repo
  public.
- If you find a real gap in iceberg-go or Lakekeeper worth reporting, write a
  short draft in `drafts/`, after searching their open and closed issues for
  duplicates (list what you searched). Never file.

