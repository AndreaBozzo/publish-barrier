package integration_test

import (
	"fmt"
	"testing"

	"github.com/apache/iceberg-go/table"

	"github.com/AndreaBozzo/publish-barrier/internal/lab"
)

func (s scenario) expireHistory(runs ...string) error {
	p := s.publisher("")
	tbl, err := p.Catalog.LoadTable(s.ctx, s.ident)
	if err != nil {
		return err
	}
	var updates []table.Update
	for _, run := range runs {
		updates = append(updates, table.NewRemoveSnapshotRefUpdate("stage/"+run))
	}
	reqs := []table.Requirement{table.AssertTableUUID(tbl.Metadata().TableUUID())}
	if _, _, err := p.Catalog.CommitTable(s.ctx, s.ident, reqs, updates); err != nil {
		return err
	}
	tbl, err = p.Catalog.LoadTable(s.ctx, s.ident)
	if err != nil {
		return err
	}
	tx := tbl.NewTransaction()
	if err := tx.ExpireSnapshots(table.WithRetainLast(1), table.WithOlderThan(0), table.WithPostCommit(false)); err != nil {
		return err
	}
	_, err = tx.Commit(s.ctx)
	return err
}

func TestScenarioRetention(t *testing.T) {
	for _, failure := range []string{"lost_ack", "crash"} {
		t.Run(failure, func(t *testing.T) {
			for _, variant := range []struct {
				name    string
				control lab.Control
			}{{"durable", ""}, {"control", lab.NoLedger}} {
				t.Run(variant.name, func(t *testing.T) {
					s := newScenario(t, "retention_"+failure+"_"+variant.name)
					s.seed()
					aID := s.stage(batchA)
					bID := s.stage(batchB)
					publishBAndExpire := func() error {
						run := s.run(s.publishCmd("", batchB))
						if err := expectRun(run, lab.Published, 0); err != nil {
							return err
						}
						return s.expireHistory(seed.RunID, batchA.RunID, batchB.RunID)
					}
					var recovered runResult
					if failure == "lost_ack" {
						proxy := newCommitProxy(t, gatewayTimeout, true, publishBAndExpire)
						recovered = s.run(s.publishCmd(proxy.catalogURL, batchA, "-control", string(variant.control)))
						proxy.requireStatuses(t, 200)
					} else {
						proxy := newCommitProxy(t, holdResponse, true, nil)
						s.killAfterApply(proxy, s.publishCmd(proxy.catalogURL, batchA, "-control", string(variant.control)))
						proxy.requireStatuses(t, 200)
						must(t, publishBAndExpire())
						recovered = s.run(s.realPublish(batchA))
					}
					reading := s.read("retention: recovered after expiry")
					must(t, expectView(reading, batchB, bID, 1, []int64{bID}))
					tbl, err := s.publisher("").Catalog.LoadTable(s.ctx, s.ident)
					must(t, err)
					if tbl.SnapshotByName("stage/A") != nil || tbl.Metadata().SnapshotByID(aID) != nil {
						t.Fatal("snapshot A and its stage ref should have expired")
					}
					verdict := func(got runResult) error {
						if err := expectRun(got, lab.Superseded, 2); err != nil {
							return err
						}
						if got.EverOnMain == nil || !*got.EverOnMain || got.SnapshotID == nil || *got.SnapshotID != aID {
							return fmt.Errorf("recovery lost publication history for %d: %+v", aID, got.Result)
						}
						return nil
					}
					replayed := s.run(s.realPublish(batchA))
					if variant.control == lab.NoLedger {
						for _, result := range []runResult{recovered, replayed} {
							must(t, expectRun(result, lab.Superseded, 2))
							if result.EverOnMain == nil || *result.EverOnMain {
								t.Fatal("control did not lose prior visibility")
							}
							requireControlFailure(t, verdict(result))
						}
					} else {
						must(t, verdict(recovered))
						must(t, verdict(replayed))
					}
					older := lab.Batch{RunID: "older-never-published", Seq: 0, Rows: 3}
					late := s.run(s.realPublish(older))
					must(t, expectRun(late, lab.Superseded, 2))
					if late.EverOnMain == nil || *late.EverOnMain {
						t.Fatal("the late run was never visible")
					}
					requireSameView(t, reading, s.read("retention: after older repeats"))
				})
			}
		})
	}
}
