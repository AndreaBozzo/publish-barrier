# publish-barrier: plan

## Question

Can a small Go publisher, using only iceberg-go v0.8.0 against a Lakekeeper REST
catalog, make "make batch B visible" safe under retries, lost acknowledgements,
crashes and runs that finish out of order, with no coordinator other than the
catalog itself?

Background: an earlier experiment with iceberg-rust 0.10 answered no, because its
`Transaction` rebases onto the latest table before committing, so a writer cannot
pin the commit to the snapshot it checked. iceberg-go v0.8.0 exposes
`catalog.Catalog.CommitTable(ctx, ident, []table.Requirement, []table.Update)`
publicly (catalog/catalog.go:127, catalog/rest/rest.go:1865), with
`table.AssertRefSnapshotID` (table/requirements.go:294) and
`table.NewSetSnapshotRefUpdate` (table/updates.go:544). The REST catalog maps 409
to `ErrCommitFailed` and 500/502/503/504 to `ErrCommitStateUnknown`; transport
errors (connection reset, context deadline) come back as plain errors from
`cl.Do` (rest.go `do`/`doPost`). This plan tests whether those pieces are enough.

## Environment

- Lakekeeper v0.15.1 REST catalog: `http://127.0.0.1:28181/catalog`
  (management API under `/management/v1`, no auth). Health: `/health`.
- S3-compatible storage (silo, MinIO API): `http://127.0.0.1:29000`, user
  `cdclab-silo-user`, password `cdclab-silo-pass`, region `local-01`. Inside the
  Docker network Lakekeeper reaches it as `http://silo.localhost:29000`; from the
  host use `127.0.0.1:29000`. Path-style access.
- Compose file: `compose/docker-compose.yml`, project `pubbar`. No warehouse or
  bucket exists yet: create them from code (bootstrap step, idempotent).
- Go 1.26. Everything goes over HTTP.

## Design to implement (adjust if the evidence says so, and say why)

- One table, `demo.orders`, a few columns plus `batch_id`.
- Each run has a `run_id` and a monotonic `batch_seq` (stands for the source
  watermark). A run writes its batch as a new snapshot on a staging branch
  `stage/<run_id>` and records `publish.run-id` and `publish.batch-seq` in the
  snapshot summary. Staging must not move `main`.
- Gate inputs are files, not real tools: a dataprof-style verdict JSON
  (`{"verdict": "pass"|"fail"|"inconclusive"}`) and a dbt `run_results.json`
  (publish only if every result has status `success`). Keep fixtures in
  `testdata/`.
- Publish = one `CommitTable` call with requirements
  `[AssertTableUUID, AssertRefSnapshotID("main", <main id the publisher read>)]`
  and update `SetSnapshotRef("main", <staged snapshot id>, branch)`. Before it,
  refuse if main's current `publish.batch-seq` >= this run's (older run loses).
- Recovery: on `ErrCommitStateUnknown`, any transport error or a context
  deadline during the commit, do not blindly retry. Reload the table and decide
  from catalog state alone (main's snapshot, the snapshot log, summaries) whether
  this run's snapshot was published. Only then retry or stop.
- The publisher is a CLI (`cmd/publish`) with distinct exit codes and one JSON
  line of output per run. Outcomes at least: `published`, `already_published`
  (recovered after unknown outcome or a repeated call), `superseded` (a newer
  batch is on main; say whether ours was ever on main), `gate_failed`,
  `gate_inconclusive`, `conflict_retry_exhausted`, `error`.
- A separate reader (`cmd/read`) scans `main` through iceberg-go and prints row
  count, distinct `batch_id`s and the snapshot id. Every scenario verdict is
  based on what this reader sees, not on what the publisher reports.

## Scenarios (automated, against the real Lakekeeper)

Run them with `go test ./... -run Scenario -count=1`, catalog URL from an env var
with the defaults above. Each test creates its own namespace or table, so runs
do not interfere.

- **S1 inconclusive gate.** Gate says inconclusive. main unchanged; reader sees
  the previous version; exit code is the inconclusive one.
- **S2 lost acknowledgement.** Put a Go reverse proxy between publisher and
  Lakekeeper that forwards the commit POST, lets Lakekeeper apply it, then
  returns 504 (variant a) or closes the connection without a response (variant
  b). The publisher must end `already_published`; main advanced exactly once;
  the number of snapshots and of main's snapshot-log entries is what one publish
  produces.
- **S3 crash after commit.** Run the publisher as a child process through the
  proxy; the proxy holds the commit response; the test kills the child once
  Lakekeeper has applied the commit. Restart with the same `run_id`: result
  `already_published`, no second advance.
- **S4 reverse order.** Runs A (seq 1) and B (seq 2) are staged. B publishes
  first; A then must end `superseded` and main stays on B. Variant with a real
  race: a failpoint (env var or hook) holds A between reading main and
  committing; B commits in that window; A's commit must get 409 from
  `AssertRefSnapshotID`, reload and refuse. Assert that the 409 actually
  happened (count it at the proxy). A race test that never contends proves
  nothing: in an earlier experiment an in-process catalog serialized everything
  and the race test passed for the wrong reason.
- **S5 controls.** Show each protection matters. Build variants (build tag or
  flag, not edits you undo by hand): (a) without `AssertRefSnapshotID`, S4's race
  lets the older run overwrite main; (b) without the batch-seq check, S4's
  ordered case lets A replace B; (c) without recovery (blind retry or plain
  fail), S2 reports wrong or advances twice. Each control must fail its
  scenario; the full publisher must pass it.
- **S6 what iceberg-go reports.** Record exactly which error value and type
  CommitTable returns for: 409, 504, connection closed after the server applied
  the commit, and a client context deadline. Is any of the last two
  `ErrCommitStateUnknown`? Note whether the high-level `table.Transaction.Commit`
  path behaves the same or retries/rebases (read table/transaction.go at
  v0.8.0 and run it once through the proxy).

## Deliverables

- Go module at the repo root (`go.mod` pinning `github.com/apache/iceberg-go
  v0.8.0`), `cmd/publish`, `cmd/read`, `internal/...`, tests, `testdata/`.
- `README.md`: what it is, how to run, the answer in three lines.
- `REPORT.md`: answer to the question; one table with scenario, expected,
  observed (reader output), pass/fail; the control table (S5) with each control
  failing; the S6 findings with file:line references into iceberg-go v0.8.0;
  limitations (single table, one catalog, no auth, no real dataprof/dbt);
  open questions. If S6 shows a gap worth reporting upstream, write a short
  draft in `drafts/`, never file it.
- Raw outputs of the final run in `evidence/` (test log, reader JSON).

