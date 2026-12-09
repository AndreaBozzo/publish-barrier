package integration_test

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"testing"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"

	"github.com/AndreaBozzo/publish-barrier/internal/lab"
)

func (s scenario) pair(label string) []lab.Reading {
	s.t.Helper()
	var readings []lab.Reading
	s.readJSON(label, &readings, "-multi")
	if len(readings) != 2 {
		s.t.Fatalf("reader returned %d tables", len(readings))
	}
	return readings
}

func (s scenario) seedPair() []lab.Reading {
	s.t.Helper()
	must(s.t, expectRun(s.run(s.publishCmd("", seed, "-multi")), lab.Published, 0))
	readings := s.pair("pair seed")
	for _, read := range readings {
		must(s.t, expectView(read, seed, *read.SnapshotID, 1, []int64{*read.SnapshotID}))
	}
	return readings
}

func (s scenario) stagePair(batch lab.Batch) map[string]int64 {
	s.t.Helper()
	run := s.run(s.realPublish(batch, "-multi", "-stage-only"))
	must(s.t, expectRun(run, lab.Staged, 7))
	if len(run.Snapshots) != 2 {
		s.t.Fatalf("stage returned %d table IDs", len(run.Snapshots))
	}
	return run.Snapshots
}

func requirePairAdvance(t *testing.T, before, after []lab.Reading, batch lab.Batch, ids map[string]int64, snapshots int) {
	t.Helper()
	for i, read := range after {
		id := ids[read.Table]
		must(t, expectView(read, batch, id, snapshots, []int64{*before[i].SnapshotID, id}))
	}
}

func TestScenarioS8Multi(t *testing.T) {
	t.Run("bound receipt", func(t *testing.T) {
		s := newScenario(t, "s8_bound")
		before := s.seedPair()
		ids := s.stagePair(batchA)
		receipt := s.realReceipt(batchA, ids, "")
		must(t, expectRun(s.run(s.realPublish(batchA, "-multi", "-receipt", receipt)), lab.Published, 0))
		requirePairAdvance(t, before, s.pair("S8 bound publish"), batchA, ids, 2)
		for _, ident := range lab.TableIdentifiers(s.ident[0], true) {
			s.requireReceiptRecorded(ident, batchA.RunID, receipt, ids[s.ident[0]+"."+ident[1]])
		}
	})
	t.Run("lost ack and stale arrival", func(t *testing.T) {
		s := newScenario(t, "s8_ack")
		before := s.seedPair()
		s.stagePair(batchA)
		ids := s.stagePair(batchB)
		proxy := newCommitProxy(t, gatewayTimeout, true, nil)
		must(t, expectRun(s.run(s.publishCmd(proxy.catalogURL, batchB, "-multi")), lab.AlreadyPublished, 6))
		proxy.requireTransaction(t, 200)
		requirePairAdvance(t, before, s.pair("S8 recovered lost ack"), batchB, ids, 3)
		run := s.run(s.realPublish(batchA, "-multi"))
		must(t, expectRun(run, lab.Superseded, 2))
		if run.EverOnMain == nil || *run.EverOnMain {
			t.Fatal("older run should never have been visible")
		}
		requirePairAdvance(t, before, s.pair("S8 after stale arrival"), batchB, ids, 3)
	})
	t.Run("crash restart", func(t *testing.T) {
		s := newScenario(t, "s8_crash")
		before := s.seedPair()
		ids := s.stagePair(batchA)
		proxy := newCommitProxy(t, holdResponse, true, nil)
		s.killAfterApply(proxy, s.publishCmd(proxy.catalogURL, batchA, "-multi"))
		proxy.requireTransaction(t, 200)
		requirePairAdvance(t, before, s.pair("S8 before crash restart"), batchA, ids, 2)
		must(t, expectRun(s.run(s.realPublish(batchA, "-multi")), lab.AlreadyPublished, 6))
		requirePairAdvance(t, before, s.pair("S8 after crash restart"), batchA, ids, 2)
	})
	t.Run("second requirement and split control", func(t *testing.T) {
		for _, control := range []lab.Control{"", lab.SplitCommit} {
			t.Run("atomic="+fmt.Sprint(control == ""), func(t *testing.T) {
				s := newScenario(t, "s8_second")
				before := s.seedPair()
				a := s.stagePair(batchA)
				b := s.stagePair(batchB)
				idents := lab.TableIdentifiers(s.ident[0], true)
				other := s.publisher("")
				other.Ident = idents[1]
				proxy := newCommitProxy(t, passThrough, true, nil)
				p := s.publisher(proxy.catalogURL)
				p.Control = control
				p.BeforeCommit = func(ctx context.Context) error {
					if got := other.Publish(ctx, batchB, b[before[1].Table]); got.Outcome != lab.Published {
						return fmt.Errorf("second writer: %+v", got)
					}
					return nil
				}
				result := p.PublishFixtures(s.ctx, batchA, idents, []int64{a[before[0].Table], a[before[1].Table]})
				t.Logf("multi publisher: %+v", result)
				first := s.read("S8 after second-table conflict, orders")
				second := s.read("S8 after second-table conflict, order_lines", "-table", "order_lines")
				must(t, expectView(second, batchB, b[second.Table], 3, []int64{*before[1].SnapshotID, b[second.Table]}))
				noAdvance := expectView(first, seed, *before[0].SnapshotID, 3, before[0].MainLog)
				if control == lab.SplitCommit {
					proxy.requireStatuses(t, 200, 409)
					requireControlFailure(t, noAdvance)
					must(t, expectView(first, batchA, a[first.Table], 3, []int64{*before[0].SnapshotID, a[first.Table]}))
				} else {
					proxy.requireTransaction(t, 409)
					must(t, noAdvance)
					if result.Outcome != lab.Superseded || result.EverOnMain == nil || *result.EverOnMain {
						t.Fatalf("unexpected second-table conflict result: %+v", result)
					}
				}
				cmd := s.cmd("read", "", "-multi")
				out, err := cmd.Output()
				var exit *exec.ExitError
				if !errors.As(err, &exit) || len(out) != 0 {
					t.Fatalf("group reader must reject a unilateral move, got %q and %v", out, err)
				}
				t.Logf("group reader rejected unilateral visibility: %s", exit.Stderr)
			})
		}
	})
	t.Run("multi 400 classification", func(t *testing.T) {
		s := newScenario(t, "s8_reject")
		before := s.seedPair()
		ids := s.stagePair(batchA)
		proxy := newCommitProxy(t, rejectBeforeForward, true, nil)
		cat := s.publisher(proxy.catalogURL).Catalog
		var commits []table.TableCommit
		for i, ident := range lab.TableIdentifiers(s.ident[0], true) {
			tbl, err := cat.LoadTable(s.ctx, ident)
			must(t, err)
			commits = append(commits, table.TableCommit{
				Identifier: ident,
				Requirements: []table.Requirement{table.AssertTableUUID(tbl.Metadata().TableUUID()),
					table.AssertRefSnapshotID(table.MainBranch, before[i].SnapshotID)},
				Updates: []table.Update{
					table.NewSetSnapshotRefUpdate(table.MainBranch, ids[before[i].Table], table.BranchRef, 0, 0, 0),
				},
			})
		}
		tc, ok := catalog.As[catalog.TransactionalCatalog](cat)
		if !ok {
			t.Fatal("REST catalog lacks CommitTransaction")
		}
		err := tc.CommitTransaction(s.ctx, commits)
		recordError(t, err)
		if !errors.Is(err, rest.ErrBadRequest) || errors.Is(err, table.ErrCommitRejected) {
			t.Fatalf("multi-table 400 mapping changed: %v", err)
		}
		proxy.requireStatuses(t)
		for i, reading := range s.pair("S8 multi 400 before forwarding") {
			must(t, expectView(reading, seed, *before[i].SnapshotID, 2, before[i].MainLog))
		}
		retry := newCommitProxy(t, rejectBeforeForward, true, nil)
		must(t, expectRun(s.run(s.publishCmd(retry.catalogURL, batchA, "-multi")), lab.Published, 0))
		retry.requireTransaction(t, 200)
		requirePairAdvance(t, before, s.pair("S8 after reconciling unclassified 400"), batchA, ids, 2)
	})
}
