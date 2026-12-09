# Publish barrier, round 2

Lakekeeper v0.15.1 published two Iceberg snapshots in one REST transaction
after dataprof and dbt passed on the staged data. A stale requirement on the
second table rejected the whole transaction. An atomic table property preserved
the result and evidence after the stage ref and snapshot log entry expired.

## What changed

- The exporter loads a table by name, records its UUID and scans the requested snapshot
  ID. It writes one Parquet file and a manifest with the table identity, run,
  snapshot, row count and SHA-256. dataprof 0.15.1 applies a minimum of two
  rows and zero percent nulls on `order_id`. dbt-duckdb 1.11.1 on dbt-core
  1.10.23 and Python 3.13 tests non-null and unique order IDs and an amount
  in the inclusive range 0 to 1,000,000 cents. Both tools read the same export.
- The publisher checks the receipt against every candidate's table UUID, run,
  snapshot and row count. It hashes the Parquet and both native results, parses
  the exact result bytes it hashed, and requires all three named dbt tests.
  Binding failures exit 8. A failed gate exits 3 and an inconclusive dataprof
  result exits 4. The round 1 fixture path is explicit.
- The main move and `publish.run.<run_id>` property update share a commit.
  The property records the snapshot ID, sequence, receipt digest and that
  table's evidence. It is installed only with publication, while the staged
  snapshot summary is immutable and predates gate execution. One property
  per run avoids read-modify-write of a shared JSON log and survives snapshot
  expiry. A retry can recover a published run from catalog metadata without
  reopening its local artifacts. Older round 1 runs retain history-based
  recovery for as long as their original main metadata is available.
- Each table contributes an explicit UUID, main-head and stage-head requirement
  to the atomic request. After a conflict or ambiguous response, the publisher
  reads fresh versions before deciding whether to retry. The group reader
  loads both metadata locations twice, then scans the pinned snapshots and
  rejects a mixed batch. Separate table reads can straddle a concurrent
  publish, and a writer outside the protocol can advance a table on its own.

## S7, S8 and retention

Every visibility observation comes from the independent reader. `previous`
has 2 rows, `A` has 3, and `B` has 5. Brackets in the observations list
main snapshot log entries by batch. The raw output includes exact snapshot
IDs. [Reader outputs](../evidence/round2/reader.jsonl), [test log](../evidence/round2/test.log)

| Scenario | Expected | Observed reader output and publisher behavior | Verdict |
|---|---|---|---|
| S7 foreign receipt | Refuse a passing receipt from another run | 2 rows, `previous`, log `[previous]`. Exit 8. | Pass |
| S7 foreign snapshot ID | Refuse even when the candidate's run and row count are substituted into the foreign receipt | 2 rows, `previous`, log `[previous]`. Exit 8 named the candidate snapshot. | Pass |
| S7 tampered files | Refuse each hash mismatch | Appending a byte to dataprof JSON, dbt JSON or Parquet independently left 2 rows, `previous`, log `[previous]`. All exited 8. | Pass |
| S7 dataprof fails | Keep main when dataprof fails and dbt passes | The one-row export failed dataprof's `min_rows`. All 3 dbt tests passed. Reader stayed at 2 rows, `previous`, log `[previous]`. Exit 3. | Pass |
| S7 dbt fails | Keep main when dbt fails and dataprof passes | dataprof passed. The negative amount produced one failing `amount_in_range` row. Reader stayed at 2 rows, `previous`, log `[previous]`. Exit 3. | Pass |
| S7 both pass | Publish the exact gated snapshot and persist proof | 3 rows, `A`, its staged ID and log `[previous,A]`. Exit 0. Reloaded metadata matched the receipt digest and gated snapshot. | Pass |
| S8 bound pair | Publish both table snapshots with one receipt | Both readers reported 3 rows, `A`, the respective staged IDs and `[previous,A]`. Each catalog record carried the same receipt digest and its table's evidence. | Pass |
| S8 stale second requirement | Reject the pair after a different writer moves only the second table | The transaction returned 409. Orders stayed at 2 rows, `previous`, log `[previous]`. Order lines stayed on the competing writer's 5 rows, `B`, log `[previous,B]`. Neither advanced to A. The group reader rejected the deliberately split state. | Pass |
| S8 lost acknowledgement | Recover with one advance per table | The proxy withheld the successful transaction response. Both tables read 5 rows, `B`, their staged IDs and `[previous,B]`. The publisher returned `already_published`. | Pass |
| S8 older run after B | Leave B visible in both tables | Replaying staged A returned `superseded`, `ever_on_main=false`. Both readers still had 5 rows, `B`, and `[previous,B]`. | Pass |
| S8 crash and restart | Restart after the commit without a second advance | Both before and after restart, each table had 3 rows, `A`, the same staged ID and `[previous,A]`. Restart returned `already_published`. | Pass |
| S8 ambiguous multi-table 400 | Observe the unclassified response and reconcile before retrying | The raw rejected request left both readers on `previous`. The publisher retried a fresh one-shot 400 and both readers advanced to `A` once. | Pass |
| Retention, lost acknowledgement | After B publishes and A expires, report A was previously visible | B had 5 rows, one snapshot and log `[B]`. The original publisher and a replay returned `superseded` with `ever_on_main=true` and A's original ID. | Pass |
| Retention, crash and restart | Recover A's publication after B publishes and A expires | B had 5 rows, one snapshot and log `[B]`. Restart and replay returned `superseded` with `ever_on_main=true` and A's original ID. | Pass |
| Retention, older unpublished run | Keep B and report no prior visibility | `superseded` with `ever_on_main=false`. B retained the same ID, 5 rows, one snapshot and log `[B]`, with and without A's ledger record. | Pass |

The retention tests removed the three stage refs, expired snapshots with
`WithRetainLast(1)` and `WithOlderThan(0)`, and verified that A's snapshot
was actually gone. File deletion was deferred with `WithPostCommit(false)`.
Snapshot expiry damaged recovery evidence in the controls, while the
watermark on B still prevented an older run from taking over.

Keep pending stage refs, their snapshots and their gate files for the full
retry window. Once published, stage refs and old snapshots can follow normal
reader retention, while the current table must keep the publication record
through the retry window and the original files through the audit window.

## Controls

| Disabled protection | Observed when disabled | Control verdict |
|---|---|---|
| Round 1 main-head requirement | Stale A overwrote B after Lakekeeper accepted the unfenced commit. | Failed |
| Round 1 batch watermark | A overwrote B in arrival order. | Failed |
| Round 1 ambiguous-outcome recovery | The publisher returned `error` while the reader already saw A. | Failed |
| Retention record, lost acknowledgement | Reader stayed on B after expiry, but recovery reported `ever_on_main=false` for A. | Failed |
| Retention record, crash and restart | Reader stayed on B after expiry, but restart lost A's ID and reported `ever_on_main=false`. | Failed |
| Atomic transaction replaced by two single-table commits | Orders advanced to A, then the order lines commit returned 409. Raw readers saw 3 rows of A and 5 rows of the competing B. The group reader rejected the pair. | Failed |
| Receipt snapshot or file hash guard removed individually | The focused binding test accepted the wrong snapshot or the affected bytes, then passed with the original code. | Failed |

## API findings and deviations

`table.ErrCommitRejected` is defined at `table/table.go:72-84` in v0.8.0.
The single-table REST wrappers are at `catalog/rest/rest.go:123-126` and
`1894-1901`. The raw error handler attaches the status cause at `696-756`.
The 400 proxy test matched both `rest.ErrBadRequest` and
`table.ErrCommitRejected`. The publisher stopped with exit 1 without a
forwarded commit and the reader stayed on `previous`. A 409 matched
`table.ErrCommitFailed` and triggered a reload. A 504 matched
`rest.ErrCommitStateUnknown`, while connection closure and the client
deadline surfaced as `*url.Error` wrapping EOF and the deadline respectively.
All three ambiguous responses recovered through catalog state.
[iceberg-go v0.8.0 REST source](https://github.com/apache/iceberg-go/blob/v0.8.0/catalog/rest/rest.go),
[table error definitions](https://github.com/apache/iceberg-go/blob/v0.8.0/table/table.go#L53-L84)

`MultiTableTransaction.AddTransaction` accepts a `*table.Transaction` at
`catalog/multi_table_transaction.go:78`. It obtains each transaction's
original payload and submits it once at `120-149`. `table/commit.go:58-98`
derives the branch requirement from the transaction's base and has no rebase
path. `ReplaceBranch` installs the explicit pin at
`table/manage_snapshot_refs.go:144-168`. The publisher uses the existing
public `catalog.TransactionalCatalog.CommitTransaction` with its own
`[]table.TableCommit` to keep the same explicit requirements as the
single-table path. REST serializes them at `catalog/rest/rest.go:1929-1998`.
Lakekeeper returned HTTP 200 on successful multi-table POSTs. The REST
specification lists HTTP 204, and iceberg-go accepted the observed 200.
[Multi-table helper](https://github.com/apache/iceberg-go/blob/v0.8.0/catalog/multi_table_transaction.go),
[transaction payload](https://github.com/apache/iceberg-go/blob/v0.8.0/table/commit.go),
[Lakekeeper status draft](drafts/lakekeeper-multi-table-commit-status.md), filed as [lakekeeper#2388](https://github.com/lakekeeper/lakekeeper/issues/2388)

The multi-table REST status map at `catalog/rest/rest.go:1984-1991` omits
the single-table `ErrCommitRejected` wrappers. With an injected 400, it
returned `rest.ErrBadRequest` alone. The publisher treated the result as
ambiguous and safely reconciled before retry. The original PR explicitly
left that path out of scope. The draft records the open and closed
issue searches and proposes reusing the status map. [Upstream draft](drafts/iceberg-go-multi-table-commit-rejection.md), filed as [iceberg-go#2868](https://github.com/apache/iceberg-go/issues/2868)

## Is this more than a spike?

Iceberg's WAP workflow already stages on an audit branch, validates it and
promotes it with a fast-forward. iceberg-go already supplies branch
operations and explicit requirements. The Iceberg REST protocol defines the
atomic multi-table endpoint and Lakekeeper implements it. Nessie can publish
changes across multiple tables by merging a catalog branch or committing
several changes together, and can pin a reader to one catalog commit hash.
[Iceberg WAP](https://iceberg.apache.org/docs/latest/branching/),
[iceberg-go API](https://go.iceberg.apache.org/api.html),
[Iceberg REST OpenAPI](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml),
[Lakekeeper](https://github.com/lakekeeper/lakekeeper),
[Nessie transactions](https://projectnessie.org/guides/transactions/)

The contribution here is a tested Go orchestration pattern for the REST
catalog path. It binds native dataprof and dbt evidence to exact immutable
snapshots, checks the source watermark across a fixed group, and commits
the evidence and retry record alongside visibility. The verification includes
real HTTP faults, a process kill and snapshot expiry on Lakekeeper. The
receipt trusts the exporter and gate runner. Hashes detect inconsistent
artifacts, while someone who can replace the receipt and all its files can
construct a different bundle.

A real pipeline still needs catalog and storage auth, verified semantics for
each supported catalog, configurable table groups, schemas, input writers and
gate policies, packaged and locked runtime dependencies, and a durable
artifact store with controlled write access. It also needs a measured retry
window and a pruning policy for the per-run properties, which currently grow
with successful publishes. Catalog failover, storage loss and cross-table
business checks were outside this round. The two tables exercise the commit
boundary with the same synthetic schema and rows.

### Gaps noticed

- The demo uses a fixed two-table group and schema. Its checks are local to
  each table, so it cannot express order-to-line referential integrity.
- Catalog and artifact bindings are local. Production deployments need
  retention settings for each pipeline and a way to manage ledger growth.

## Verification

`go test ./... -count=1 -v` passed on Go 1.26.4 against the local
Lakekeeper v0.15.1 stack, with uv running dataprof 0.15.1 and dbt-duckdb
1.11.1. The integration package took 199 seconds and wrote 102 reader
outputs, round 1 scenarios included. `go vet ./...` passed and
`gofmt -l .` returned no output. [Test log](../evidence/round2/test.log)

The evidence holds the native dataprof and dbt results, the manifests,
receipts and small Parquet files of the passing case and of both single-gate
failures, as that run wrote them. Each file matches its receipt hash; git
stores `evidence/` byte for byte so the hashes still hold after a clone.
The receipt controls disabled one comparison at a time and reran the binding
test against the unchanged source.
[Passing bundle](../evidence/round2/pass/),
[dataprof failure](../evidence/round2/fail-dataprof/),
[dbt failure](../evidence/round2/fail-dbt/),
[receipt controls](../evidence/round2/receipt-controls.log)
