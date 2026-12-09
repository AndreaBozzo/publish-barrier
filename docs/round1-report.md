# Publish barrier experiment

## Answer

Yes, for a single Iceberg table whose writers follow the protocol and whose
stage refs and main history are retained through recovery. Lakekeeper v0.15.1
enforced the snapshot-ID requirement supplied through iceberg-go v0.8.0. The
watermark check blocks a stale or equal sequence, and the requirement ensures
the checked head is still current when Lakekeeper applies the update. Each
publish attempt moves `main` to an existing snapshot in one catalog commit.

On a conflict or ambiguous response, the publisher reloads catalog metadata
using a context independent of the individual commit deadline. The current
snapshot proves a run is already visible. The snapshot log proves prior
visibility when a newer run is current. If the run is absent and the latest
watermark still permits it, the publisher retries with a new assertion for the
head it just checked and the same staged snapshot ID. An older in-flight attempt
then either wins once or fails its assertion. If the reader sees a newer head,
any older in-flight attempt is fenced out.

The stage commit is also explicit. `NewTransactionOnBranch`, `Overwrite` and
`TableCommit` produce the snapshot and updates. The publisher submits those
updates with an absent-stage-ref requirement and a main-head requirement
because the missing branch inherits main as its parent. A retry reuses any
matching stage the catalog already contains. A stable run ID identifies the
synthetic batch. A mismatched sequence or row count for an existing run is
rejected. Lakekeeper management HTTP and the AWS S3 SDK are used only for
bootstrap. Iceberg operations go through iceberg-go.

## Scenario results

The tests built and invoked `cmd/read` as a separate process. The table uses
snapshot labels for readability. `previous` is the seeded two-row snapshot,
`A` is the three-row batch with sequence 1, and `B` is the five-row batch with
sequence 2. Brackets list the reader's main snapshot log in order. The exact
snapshot IDs, rows, batch IDs and counts are in [reader.jsonl](../evidence/round1/reader.jsonl).
Publisher outcomes, the proxy's upstream statuses and all assertions are in
[test.log](../evidence/round1/test.log).

| Scenario | Expected | Observed reader output and required publisher behavior | Verdict |
|---|---|---|---|
| S1 inconclusive gate | Keep the prior head and return exit 4 | 2 rows, `["previous"]`, same snapshot ID and log `[previous]`. Two snapshots include the staged A. The inconclusive verdict exited 4. A dataprof failure and a dbt failure each exited 3 and left the same reader view. | Pass |
| S2a 504 after apply | Recover with one main advance | 3 rows, `["A"]`, A's staged ID, 2 snapshots and log `[previous,A]`. One upstream 200, then `already_published` (exit 6). | Pass |
| S2b connection closed after apply | Recover with one main advance | Same reader shape as S2a, with one upstream 200 and `already_published` (exit 6). The proxy used a fresh client connection to surface EOF. | Pass |
| S2 commit deadline | Reconcile after the individual attempt's context expires | 3 rows, `["A"]`, 2 snapshots and `[previous,A]`. One upstream 200 and `already_published`. | Pass |
| S2 504 before forwarding | Reload and commit the original stage once | 3 rows, `["A"]`, 2 snapshots and `[previous,A]`. Only the second request reached Lakekeeper. The publisher returned `published` (exit 0). | Pass |
| S2 newer publish before reload | Keep B and report A was previously visible | 5 rows, `["B"]`, 3 snapshots and `[previous,A,B]`. A returned `superseded` (exit 2) with `ever_on_main=true`. | Pass |
| S3 crash after apply | Restart the same run without a second advance | The reader before and after restart returned the same A ID, 3 rows, `["A"]`, 2 snapshots and `[previous,A]`. The killed process produced no JSON. Restart returned `already_published` (exit 6). | Pass |
| S4 B then A | Keep B and report A was never visible | 5 rows, `["B"]`, B's staged ID, 3 snapshots and `[previous,B]`. A exited 2 with `ever_on_main=false`. | Pass |
| S4 stale-read race | Reject A's stale commit with a real 409 | The proxy counted one upstream 409 for A after B advanced main. The reader still showed B's ID, 5 rows, `["B"]`, 3 snapshots and `[previous,B]`. A returned `superseded` with `ever_on_main=false`. | Pass |
| S4 repeat a previously published A | Keep B and report A was previously visible | 5 rows, `["B"]`, 3 snapshots and `[previous,A,B]` before and after the repeat. A exited 2 with `ever_on_main=true`. | Pass |
| S6 error and transaction paths | Match errors against actual reader visibility | The raw conflict and transaction conflict probes read B. The lost-response and keyed-replay probes read A with 3 rows, 2 snapshots and `[previous,A]`. The specific errors are below. | Pass |

### S5 controls

The controls used the same scenario assertions as the full publisher and
the suite required each control to fail those assertions.

| Disabled protection | Scenario | Observed | Control verdict |
|---|---|---|---|
| `AssertRefSnapshotID("main", ...)` | S4 stale-read race | A's stale commit received HTTP 200. The reader changed from B to A and showed 3 rows, `["A"]` and `[previous,B,A]`. | Failed |
| Batch-sequence check | S4 B then A | A read the current B head and replaced it. The reader showed 3 rows, `["A"]` and `[previous,B,A]`. | Failed |
| Recovery after ambiguous errors | S2a 504 after apply | The publisher exited 1 with `error`. The reader showed A's staged snapshot with 3 rows, `["A"]`, 2 snapshots and `[previous,A]`. | Failed |

## S6 error values and transaction behavior

The following are from `rest.Catalog.CommitTable` on v0.8.0. The test log
contains the full messages including per-run IDs and URLs.

| Fault | Returned type and message or cause | `errors.Is(err, rest.ErrCommitStateUnknown)` |
|---|---|---|
| Lakekeeper 409 | `rest.errorResponse`, `CatalogCommitConflicts` with ``Requirement failed: Branch or tag `main`'s snapshot has changed``. Matches `rest.ErrCommitFailed` and `table.ErrCommitFailed`. | False |
| Proxy 504 after Lakekeeper 200 | `rest.errorResponse`, `GatewayTimeout: proxy withheld the commit response`. Unwraps to `rest.ErrCommitStateUnknown`. | True |
| Fresh connection closed after Lakekeeper 200 | `*url.Error`, `Post "<URL>": EOF`. The cause is `io.EOF` (`*errors.errorString`). | False |
| Client context deadline after Lakekeeper 200 | `*url.Error`, `Post "<URL>": context deadline exceeded`. The cause is `context.DeadlineExceeded` (`context.deadlineExceededError`). | False |

- `catalog/rest/rest.go:115–119` defines the sentinels. `CommitTable` at
  `catalog/rest/rest.go:1865–1912` maps 409 to the conflict sentinel and
  500/502/503/504 to the unknown sentinel. `handleNon200` installs the
  sentinel as the error's cause at `catalog/rest/rest.go:696–756`.
  `doPost` returns the `cl.Do` error directly at `catalog/rest/rest.go:623–626`.
- `Transaction.Commit` calls `doCommit` in
  `table/transaction.go:2759–2786`. The 504, EOF and deadline all returned
  `*table.commitStateUnknownError` on that path
  (`table/table.go:970–982`, `table/table.go:1114–1121`). The underlying
  errors and sentinel matches were preserved. A second `Commit` on the same
  transaction returned `transaction has already been committed` with no
  second POST (`table/transaction.go:119–125`, `table/transaction.go:2787–2800`).
- Retry behavior depends on the staged operation. The high-level
  `SetProperties` transaction sent two commits with upstream statuses
  `[409,200]` and applied its property after refreshing. The high-level
  `ReplaceBranch` transaction sent one commit with upstream status `[409]`
  and returned a wrapped `table.ErrCommitFailed` after refresh because its
  head requirement was pinned. The reader stayed on B in both runs. The
  refresh and requirement rewrite are at `table/table.go:820–853`. The pin is
  installed in `table/manage_snapshot_refs.go:144–168`. The raw publisher
  keeps the head it checked explicit and owns the retry and watermark logic.
- The default transport can retry a dropped connection below the commit API.
  Lakekeeper advertised an idempotency-key lifetime of 30 minutes. Iceberg-go
  enables and generates a key for the mutation in
  `catalog/rest/rest.go:416–417`, `catalog/rest/rest.go:681–691` and
  `catalog/rest/rest.go:1293`. With keep-alive enabled, a raw
  `CommitTable` returned `nil` after two upstream 200 responses with the
  same key. The reader showed just `[previous,A]`. The fresh-connection
  variant deliberately exposes the EOF that a keep-alive replay can hide.

The draft was dropped because apache/iceberg-go#2341 already covers definite commit rejections.

## Limitations and open questions

- One table, one Lakekeeper catalog, no catalog auth, synthetic full-batch
  replacements, and JSON fixtures for dataprof and dbt. No real gate tools
  or multi-table barrier were exercised.
- The guarantee assumes writers use the same watermark and immutable stage
  conventions. Manual ref movement, deleting the table, expiring stage refs,
  or pruning the main snapshot log can invalidate recovery evidence.
  A crash before a stage commit can leave unreferenced storage objects.
- The tests inject failures at HTTP and process boundaries. They leave the
  local test namespaces and demo table in the running stack. Catalog failover
  and recovery after storage loss remain open.
- How long must stage refs and the publication log be kept to cover retries
  in an actual pipeline? If the planned retention is shorter, would an
  atomic, durable receipt in the same commit preserve the required history?
- How should real gate artifacts be bound to the exact staged snapshot so
  that a retry can verify their provenance?

## Verification

The final run used Go 1.26.4 on Windows against the running Lakekeeper v0.15.1
stack. `go test ./... -run Scenario -count=1 -v` passed in 57.827 seconds and
produced 61 independent reader outputs. `go vet ./...` passed.
`gofmt -l .` produced no output.
