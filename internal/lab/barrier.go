package lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

const ledgerPrefix = "publish.run."

type publication struct {
	SnapshotID int64         `json:"snapshot_id"`
	BatchSeq   int64         `json:"batch_seq"`
	Rows       int           `json:"rows"`
	Bad        string        `json:"bad,omitempty"`
	ReceiptSHA string        `json:"receipt_sha256,omitempty"`
	Evidence   *GateEvidence `json:"evidence,omitempty"`
}

func publishedRun(meta table.Metadata, batch Batch) (*publication, error) {
	raw, found := meta.Properties()[ledgerPrefix+batch.RunID]
	if !found {
		return nil, nil
	}
	var item publication
	if err := json.Unmarshal([]byte(raw), &item); err != nil {
		return nil, fmt.Errorf("decode publication for %q: %w", batch.RunID, err)
	}
	if item.SnapshotID <= 0 || item.BatchSeq != batch.Seq || item.Rows != batch.Rows || item.Bad != batch.Bad {
		return nil, fmt.Errorf("publication does not match run %q, sequence %d and row count %d", batch.RunID, batch.Seq, batch.Rows)
	}
	return &item, nil
}

func TableIdentifiers(namespace string, multi bool) []table.Identifier {
	idents := []table.Identifier{{namespace, "orders"}}
	if multi {
		idents = append(idents, table.Identifier{namespace, "order_lines"})
	}
	return idents
}

// Publish is the round 1 entry point for callers that already checked fixture gates.
func (p Publisher) Publish(ctx context.Context, batch Batch, stagedID int64) Result {
	return p.publish(ctx, batch, []table.Identifier{p.Ident}, []int64{stagedID}, nil)
}

// PublishStaged verifies a receipt before any main move. Already recorded runs
// can be reconciled even when their stage and local artifacts are gone.
func (p Publisher) PublishStaged(ctx context.Context, batch Batch, idents []table.Identifier, receiptPath string) Result {
	return p.publish(ctx, batch, idents, nil, func(stages []Manifest) (string, *verifiedReceipt, error) {
		return verifyReceipt(receiptPath, stages)
	})
}

// PublishFixtures supports the fault experiments without starting Python.
func (p Publisher) PublishFixtures(ctx context.Context, batch Batch, idents []table.Identifier, ids []int64) Result {
	return p.publish(ctx, batch, idents, ids, nil)
}

func (p Publisher) publish(ctx context.Context, batch Batch, idents []table.Identifier, ids []int64,
	gate func([]Manifest) (string, *verifiedReceipt, error),
) Result {
	if err := batch.Validate(); err != nil {
		return batch.Error(err)
	}
	if ids != nil && len(ids) != len(idents) {
		return batch.Error(errors.New("need one staged snapshot ID per table"))
	}
	fixedIDs := ids
	if ids == nil {
		fixedIDs = make([]int64, len(idents))
	}
	tables, err := loadStableTables(ctx, p.Catalog, idents)
	if err != nil {
		return batch.Error(err)
	}
	branch := "stage/" + batch.RunID
	var unknown error
	for attempt := 0; ; attempt++ {
		result := batch.Result(Published)
		result.Snapshots = make(map[string]int64, len(tables))
		allCurrent, allEver, anyEver, newer := true, true, false, false
		stages := make([]Manifest, len(tables))
		for i, tbl := range tables {
			main := tbl.CurrentSnapshot()
			staged := tbl.SnapshotByName(branch)
			record, err := publishedRun(tbl.Metadata(), batch)
			if err != nil {
				return batch.Error(err)
			}
			id := fixedIDs[i]
			switch {
			case record != nil:
				if id != 0 && id != record.SnapshotID {
					return batch.Error(fmt.Errorf("run %q was published with a different snapshot", batch.RunID))
				}
				id = record.SnapshotID
			case id == 0 && staged != nil:
				id = staged.SnapshotID
			case id == 0:
				if previous := batch.findOnMain(tbl.Metadata()); previous != nil {
					id = previous.SnapshotID
				}
			}
			fixedIDs[i] = id
			name := strings.Join(idents[i], ".")
			if id != 0 {
				result.Snapshots[name] = id
				if len(tables) == 1 {
					result.SnapshotID = &id
				}
			}
			current := id != 0 && main != nil && main.SnapshotID == id
			ever := record != nil || (id != 0 && wasOnMain(tbl.Metadata(), id))
			allCurrent = allCurrent && current
			allEver = allEver && ever
			anyEver = anyEver || ever
			if main != nil && !current && p.Control != NoBatchSeq {
				seq, err := mainSequence(main)
				if err != nil {
					return batch.Error(err)
				}
				newer = newer || seq >= batch.Seq
			}
			stages[i] = Manifest{Table: name, TableUUID: tbl.Metadata().TableUUID().String(), RunID: batch.RunID, SnapshotID: id}
			if batch.matches(staged) && staged.SnapshotID == id {
				stages[i].RowCount = int64(batch.rowCount())
			}
		}
		result.EverOnMain = &allEver
		switch {
		case allCurrent:
			result.Outcome = AlreadyPublished
			return result
		case anyEver && !allEver:
			return batch.Error(errors.New("run was visible on only part of the publish group"))
		case newer:
			result.Outcome = Superseded
			return result
		case allEver:
			result.Outcome = AlreadyPublished
			return result
		case attempt == maxAttempts:
			if unknown != nil {
				return batch.Error(fmt.Errorf("publish outcome still unconfirmed after %d attempts: %w", maxAttempts, unknown))
			}
			return batch.Result(ConflictExhausted)
		}
		for _, stage := range stages {
			if stage.RowCount == 0 {
				return batch.Error(fmt.Errorf("%s: staged snapshot reference or summary changed", stage.Table))
			}
		}
		var receipt *verifiedReceipt
		if gate != nil {
			outcome, checked, err := gate(stages)
			if outcome != "" {
				result.Outcome = outcome
				if err != nil {
					result.Error = err.Error()
				}
				return result
			}
			receipt = checked
		}
		commits := make([]table.TableCommit, 0, len(tables))
		for i, tbl := range tables {
			id := fixedIDs[i]
			reqs := []table.Requirement{table.AssertTableUUID(tbl.Metadata().TableUUID()), table.AssertRefSnapshotID(branch, &id)}
			if p.Control != NoMainRequirement {
				reqs = append(reqs, table.AssertRefSnapshotID(table.MainBranch, snapshotID(tbl.CurrentSnapshot())))
			}
			updates := []table.Update{table.NewSetSnapshotRefUpdate(table.MainBranch, id, table.BranchRef, 0, 0, 0)}
			if p.Control != NoLedger {
				item := publication{SnapshotID: id, BatchSeq: batch.Seq, Rows: batch.Rows, Bad: batch.Bad}
				if receipt != nil {
					item.ReceiptSHA = receipt.digest
					item.Evidence = receipt.byTable[stages[i].Table]
				}
				body, err := json.Marshal(item)
				if err != nil {
					return batch.Error(err)
				}
				updates = append(updates, table.NewSetPropertiesUpdate(iceberg.Properties{ledgerPrefix + batch.RunID: string(body)}))
			}
			commits = append(commits, table.TableCommit{Identifier: idents[i], Requirements: reqs, Updates: updates})
		}
		if p.BeforeCommit != nil {
			if err := p.BeforeCommit(ctx); err != nil {
				return batch.Error(err)
			}
		}
		err := p.commitGroup(ctx, commits)
		if err == nil {
			ever := true
			result.EverOnMain = &ever
			return result
		}
		if !errors.Is(err, table.ErrCommitFailed) {
			if p.Control == NoRecovery || !mayHaveCommitted(err) {
				return batch.Error(err)
			}
			unknown = err
		}
		// Reload with the parent context after a conflict or ambiguous response.
		fresh, err := loadStableTables(ctx, p.Catalog, idents)
		if err != nil {
			return batch.Error(fmt.Errorf("reload after publish attempt: %w", errors.Join(unknown, err)))
		}
		for i, tbl := range fresh {
			if tbl.Metadata().TableUUID() != tables[i].Metadata().TableUUID() {
				return batch.Error(errors.New("table UUID changed while publishing"))
			}
		}
		tables = fresh
	}
}

func (p Publisher) commitGroup(ctx context.Context, commits []table.TableCommit) error {
	ctx, cancel := context.WithTimeout(ctx, p.CommitTimeout)
	defer cancel()
	if len(commits) == 1 || p.Control == SplitCommit {
		for _, commit := range commits {
			if _, _, err := p.Catalog.CommitTable(ctx, commit.Identifier, commit.Requirements, commit.Updates); err != nil {
				return err
			}
		}
		return nil
	}
	atomic, ok := catalog.As[catalog.TransactionalCatalog](p.Catalog)
	if !ok {
		return errors.New("catalog does not support multi-table transactions")
	}
	return atomic.CommitTransaction(ctx, commits)
}

// Two matching collections establish an interval in which the chosen table
// versions coexisted. Each scan below uses those immutable metadata versions.
func loadStableTables(ctx context.Context, cat catalog.Catalog, idents []table.Identifier) ([]*table.Table, error) {
	if len(idents) == 0 {
		return nil, errors.New("need at least one table")
	}
	tables := make([]*table.Table, len(idents))
	for range maxAttempts {
		for i, ident := range idents {
			tbl, err := cat.LoadTable(ctx, ident)
			if err != nil {
				return nil, err
			}
			tables[i] = tbl
		}
		if len(tables) == 1 {
			return tables, nil
		}
		stable := true
		for i, ident := range idents {
			tbl, err := cat.LoadTable(ctx, ident)
			if err != nil {
				return nil, err
			}
			stable = stable && tbl.MetadataLocation() == tables[i].MetadataLocation()
		}
		if stable {
			return tables, nil
		}
	}
	return nil, errors.New("could not load a stable publish group")
}
