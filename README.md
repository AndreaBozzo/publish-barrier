# publish-barrier

An experiment in making a batch visible in Iceberg exactly once, using only
iceberg-go v0.8.0 and a Lakekeeper v0.15.1 REST catalog, with no
coordinator besides the catalog.

- Each run stages its batch on a branch. dataprof and dbt check an export of
  that exact snapshot, and a receipt binds their results to it by snapshot ID
  and SHA-256.
- Publishing is one catalog commit that moves `main` on every table of the
  group, guarded by a check on each table's current head and by a batch
  watermark, so a stale or older run cannot overwrite a newer one.
- The same commit writes a publication record, so a retry after a lost reply
  or a crash can tell from the catalog alone whether the run is already
  visible, even after old snapshots expire.

## Run

You need Docker, Go 1.26 and [uv](https://docs.astral.sh/uv/). Run everything
from the repository root.

```sh
docker compose -f compose/docker-compose.yml up -d   # Lakekeeper, Postgres and S3 storage

go run ./cmd/demo                      # stage, gate, publish and read one batch
go run ./cmd/demo -bad-batch dbt       # the dbt gate stops it; main does not move
go run ./cmd/demo -bad-batch dataprof  # the dataprof gate stops it

go test ./... -count=1                 # every scenario, about 3 minutes

docker compose -f compose/docker-compose.yml down -v
```

The demo creates the warehouse and bucket on first use, works in a fresh
namespace each time, and writes the export, the native gate results and the
receipt to `out/<namespace>/`. It prints each step on stderr and, on stdout,
the publisher's result and what a reader sees on `main`. The first run takes
longer while uv downloads dataprof and dbt.

Add `-multi=false` to publish `orders` alone instead of `orders` and
`order_lines` together.

## Building blocks

The demo chains three commands that the tests also run as separate processes:

- `cmd/publish` stages a batch (`-stage-only`) or publishes a staged batch
  with a receipt (`-receipt`);
- `cmd/export` writes a staged snapshot to Parquet with a manifest;
- `cmd/read` prints what a reader sees on `main`.

`gates/run.py` runs dataprof and dbt on the exports and writes the receipt.
The publisher prints one JSON line and exits with its outcome:

| Outcome | Exit |
|---|---:|
| `published` | 0 |
| `error` | 1 |
| `superseded` | 2 |
| `gate_failed` | 3 |
| `gate_inconclusive` | 4 |
| `conflict_retry_exhausted` | 5 |
| `already_published` | 6 |
| `staged` | 7 |
| `gate_unbound` | 8 |

Set `PUBBAR_CATALOG_URL` to use another catalog address, and `PUBBAR_UV` to
use another uv executable.

## Retention

Keep pending stage branches, their snapshots and their gate files for the whole
retry window. After publication, stage branches and old snapshots can follow
normal snapshot expiry. Keep the `publish.run.*` table properties for at least
the longest retry window, and the gate files for as long as the evidence must
stay auditable.

## Layout

| Path | What it holds |
|---|---|
| `cmd/` | `demo`, `publish`, `export`, `read` |
| `internal/lab/` | staging, publishing, recovery, receipts, export, reader |
| `gates/` | the dataprof check and the dbt project |
| `integration/` | scenarios against the live stack, with fault-injecting proxies |
| `testdata/` | fixture gate results for the round 1 scenarios |
| `docs/` | the plan and report of each round, and upstream drafts |
| `evidence/` | raw test logs, reader output and gate artifacts of each round |

Results: [round 1](docs/round1-report.md) (one table, fixture gates, lost
replies and crashes) and [round 2](docs/round2-report.md) (real gates,
retention, two tables).
