package lab

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

const (
	runKey      = "publish.run-id"
	seqKey      = "publish.batch-seq"
	rowsKey     = "publish.row-count"
	badKey      = "publish.bad-batch"
	maxAttempts = 5
)

const (
	Published         = "published"
	AlreadyPublished  = "already_published"
	Superseded        = "superseded"
	GateFailed        = "gate_failed"
	GateUnbound       = "gate_unbound"
	GateInconclusive  = "gate_inconclusive"
	ConflictExhausted = "conflict_retry_exhausted"
	Failed            = "error"
	Staged            = "staged"
)

type Batch struct {
	RunID string
	Seq   int64
	Rows  int
	Bad   string
}

var validRunID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`)

func (b Batch) Validate() error {
	if !validRunID.MatchString(b.RunID) || b.Seq < 0 || b.Rows < 1 || b.Rows > 10000 {
		return errors.New("need a 1–64 character run ID (letters, digits, dot, underscore or hyphen), a nonnegative sequence and 1–10000 rows")
	}
	switch b.Bad {
	case "", "dataprof", "dbt":
	default:
		return errors.New("bad batch must be dataprof or dbt")
	}
	return nil
}

type Result struct {
	Outcome    string           `json:"outcome"`
	RunID      string           `json:"run_id,omitempty"`
	BatchSeq   int64            `json:"batch_seq"`
	Snapshots  map[string]int64 `json:"snapshots,omitempty"`
	SnapshotID *int64           `json:"snapshot_id,omitempty"`
	EverOnMain *bool            `json:"ever_on_main,omitempty"`
	Error      string           `json:"error,omitempty"`
}

func (b Batch) Result(outcome string) Result {
	return Result{Outcome: outcome, RunID: b.RunID, BatchSeq: b.Seq}
}

func (b Batch) Error(err error) Result {
	result := b.Result(Failed)
	result.Error = err.Error()
	return result
}

// Control removes one safeguard for the integration experiment.
type Control string

const (
	NoMainRequirement Control = "no-main-requirement"
	NoBatchSeq        Control = "no-batch-seq"
	NoRecovery        Control = "no-recovery"
	NoLedger          Control = "no-ledger"
	SplitCommit       Control = "split-commit"
)

type Publisher struct {
	Catalog       catalog.Catalog
	Ident         table.Identifier
	CommitTimeout time.Duration
	Control       Control
	// BeforeCommit runs after the main head has been checked and before its CAS.
	BeforeCommit func(context.Context) error
}

func (p Publisher) Stage(ctx context.Context, batch Batch) (int64, error) {
	if err := batch.Validate(); err != nil {
		return 0, err
	}
	branch := "stage/" + batch.RunID
	tbl, err := p.Catalog.LoadTable(ctx, p.Ident)
	if err != nil {
		return 0, err
	}
	uuid := tbl.Metadata().TableUUID()
	for attempt := 0; ; attempt++ {
		if record, err := publishedRun(tbl.Metadata(), batch); err != nil {
			return 0, err
		} else if record != nil {
			return record.SnapshotID, nil
		}
		if staged := tbl.SnapshotByName(branch); staged != nil {
			if !batch.matches(staged) {
				return 0, fmt.Errorf("staged batch does not match run %q, sequence %d and row count %d", batch.RunID, batch.Seq, batch.Rows)
			}
			return staged.SnapshotID, nil
		}
		if previous := batch.findOnMain(tbl.Metadata()); previous != nil {
			return previous.SnapshotID, nil
		}
		if attempt == maxAttempts {
			return 0, errors.New("stage retry budget exhausted")
		}

		tx, err := tbl.NewTransactionOnBranch(branch)
		if err != nil {
			return 0, err
		}
		rows, err := batch.records()
		if err != nil {
			return 0, err
		}
		// Each run represents a full replacement of the currently visible batch.
		err = tx.Overwrite(ctx, rows, iceberg.Properties{
			runKey: batch.RunID, seqKey: strconv.FormatInt(batch.Seq, 10), rowsKey: strconv.Itoa(batch.Rows), badKey: batch.Bad,
		})
		rows.Release()
		if err != nil {
			return 0, err
		}
		commit, err := tx.TableCommit()
		if err != nil {
			return 0, err
		}
		// Preserve the original absence assertion on retries of this run.
		// Pin main as well because a missing stage branch uses main as its parent.
		commit.Requirements = append(commit.Requirements, table.AssertRefSnapshotID(table.MainBranch, snapshotID(tbl.CurrentSnapshot())))
		meta, err := p.commit(ctx, commit.Requirements, commit.Updates)
		if err == nil {
			staged := meta.SnapshotByName(branch)
			if staged == nil {
				return 0, fmt.Errorf("stage commit response omitted %q", branch)
			}
			return staged.SnapshotID, nil
		}
		if errors.Is(err, table.ErrCommitRejected) {
			return 0, fmt.Errorf("stage commit: %w", err)
		}
		fresh, reloadErr := p.Catalog.LoadTable(ctx, p.Ident)
		if reloadErr != nil {
			return 0, fmt.Errorf("stage commit failed and reload failed: %w", errors.Join(err, reloadErr))
		}
		if fresh.Metadata().TableUUID() != uuid {
			return 0, errors.New("table UUID changed while staging")
		}
		tbl = fresh
	}
}

func (p Publisher) commit(ctx context.Context, reqs []table.Requirement, updates []table.Update) (table.Metadata, error) {
	ctx, cancel := context.WithTimeout(ctx, p.CommitTimeout)
	defer cancel()
	meta, _, err := p.Catalog.CommitTable(ctx, p.Ident, reqs, updates)
	return meta, err
}

func mayHaveCommitted(err error) bool {
	return err != nil && !errors.Is(err, table.ErrCommitFailed) && !errors.Is(err, table.ErrCommitRejected)
}

func (b Batch) matches(snap *table.Snapshot) bool {
	if snap == nil || snap.Summary == nil {
		return false
	}
	props := snap.Summary.Properties
	return props[runKey] == b.RunID && props[seqKey] == strconv.FormatInt(b.Seq, 10) &&
		props[rowsKey] == strconv.Itoa(b.Rows) && props[badKey] == b.Bad
}

func (b Batch) findOnMain(meta table.Metadata) *table.Snapshot {
	if current := meta.CurrentSnapshot(); b.matches(current) {
		return current
	}
	for entry := range meta.SnapshotLogs() {
		if snap := meta.SnapshotByID(entry.SnapshotID); b.matches(snap) {
			return snap
		}
	}
	return nil
}

func (b Batch) rowCount() int {
	if b.Bad == "dataprof" {
		return 1
	}
	return b.Rows
}

func snapshotID(snap *table.Snapshot) *int64 {
	if snap == nil {
		return nil
	}
	return &snap.SnapshotID
}

func wasOnMain(meta table.Metadata, id int64) bool {
	if current := meta.CurrentSnapshot(); current != nil && current.SnapshotID == id {
		return true
	}
	for entry := range meta.SnapshotLogs() {
		if entry.SnapshotID == id {
			return true
		}
	}
	return false
}

func mainSequence(snap *table.Snapshot) (int64, error) {
	var value string
	if snap.Summary != nil {
		value = snap.Summary.Properties[seqKey]
	}
	seq, err := strconv.ParseInt(value, 10, 64)
	if err != nil || seq < 0 {
		return 0, fmt.Errorf("main snapshot %d has invalid %s %q", snap.SnapshotID, seqKey, value)
	}
	return seq, nil
}

func (b Batch) records() (array.RecordReader, error) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "order_id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "amount_cents", Type: arrow.PrimitiveTypes.Int64},
		{Name: "batch_id", Type: arrow.BinaryTypes.String},
	}, nil)
	count := b.rowCount()
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	for i := 1; i <= count; i++ {
		builder.Field(0).(*array.Int64Builder).Append(int64(i))
		amount := int64(i) * 100
		if b.Bad == "dbt" && i == 1 {
			amount = -100
		}
		builder.Field(1).(*array.Int64Builder).Append(amount)
		builder.Field(2).(*array.StringBuilder).Append(b.RunID)
	}
	rec := builder.NewRecordBatch()
	defer rec.Release()
	return array.NewRecordReader(schema, []arrow.RecordBatch{rec})
}
