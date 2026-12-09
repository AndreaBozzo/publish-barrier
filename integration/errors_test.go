package integration_test

import (
	"context"
	"errors"
	"io"
	"net/url"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"

	"github.com/AndreaBozzo/publish-barrier/internal/lab"
)

func TestScenarioS6CommitErrors(t *testing.T) {
	t.Run("409", func(t *testing.T) {
		s := newScenario(t, "s6_409")
		initial := s.seed()
		aID, bID := s.stage(batchA), s.stage(batchB)
		p := newCommitProxy(t, passThrough, true, nil)
		cat := s.publisher(p.catalogURL).Catalog
		base, err := cat.LoadTable(s.ctx, s.ident)
		must(t, err)
		must(t, expectRun(s.run(s.publishCmd("", batchB)), lab.Published, 0))
		err = s.rawCommit(s.ctx, cat.(*rest.Catalog), base, aID)
		recordError(t, err)
		if !errors.Is(err, rest.ErrCommitFailed) || !errors.Is(err, table.ErrCommitFailed) || errors.Is(err, rest.ErrCommitStateUnknown) {
			t.Fatalf("409 classified incorrectly: %v", err)
		}
		p.requireStatuses(t, 409)
		must(t, expectView(s.read("after raw 409"), batchB, bID, 3, []int64{*initial.SnapshotID, bID}))
	})
	for _, trial := range []struct {
		name string
		mode fault
	}{
		{"504", gatewayTimeout},
		{"closed", dropConnection},
		{"deadline", holdResponse},
	} {
		for _, highLevel := range []bool{false, true} {
			path := "raw"
			if highLevel {
				path = "transaction"
			}
			t.Run(path+"/"+trial.name, func(t *testing.T) {
				s := newScenario(t, "s6_"+path+"_"+trial.name)
				initial := s.seed()
				aID := s.stage(batchA)
				proxy := newCommitProxy(t, trial.mode, true, nil)
				cat := s.publisher(proxy.catalogURL).Catalog.(*rest.Catalog)
				base, err := cat.LoadTable(s.ctx, s.ident)
				must(t, err)
				var tx *table.Transaction
				if highLevel {
					tx = base.NewTransaction()
					must(t, tx.ReplaceBranch(table.MainBranch, aID))
				}
				ctx, cancel := context.WithTimeout(s.ctx, 3*time.Second)
				defer cancel()
				if tx != nil {
					_, err = tx.Commit(ctx)
				} else {
					err = s.rawCommit(ctx, cat, base, aID)
				}
				recordError(t, err)
				if errors.Is(err, rest.ErrCommitStateUnknown) != (trial.mode == gatewayTimeout) ||
					errors.Is(err, context.DeadlineExceeded) != (trial.mode == holdResponse) ||
					errors.Is(err, io.EOF) != (trial.mode == dropConnection) {
					t.Fatalf("unexpected %s error: %v", trial.name, err)
				}
				if trial.mode != gatewayTimeout {
					var transport *url.Error
					if !errors.As(err, &transport) {
						t.Fatalf("want underlying *url.Error, got %T", err)
					}
				}
				if tx != nil {
					_, again := tx.Commit(s.ctx)
					recordError(t, again)
					if again == nil || again.Error() != "transaction has already been committed" {
						t.Fatalf("ambiguous transaction accepted a second Commit: %v", again)
					}
				}
				proxy.requireStatuses(t, 200)
				must(t, expectView(s.read("after ambiguous commit"), batchA, aID, 2, []int64{*initial.SnapshotID, aID}))
			})
		}
	}
	t.Run("raw keep-alive replay", func(t *testing.T) {
		s := newScenario(t, "s6_raw_replayed")
		initial := s.seed()
		aID := s.stage(batchA)
		proxy := newCommitProxy(t, dropWithKeepAlive, true, nil)
		cat := s.publisher(proxy.catalogURL).Catalog.(*rest.Catalog)
		base, err := cat.LoadTable(s.ctx, s.ident)
		must(t, err)
		err = s.rawCommit(s.ctx, cat, base, aID)
		t.Logf("CommitTable with keep-alive: %T %v", err, err)
		must(t, err)
		proxy.requireStatuses(t, 200, 200)
		proxy.requireSameKey(t)
		must(t, expectView(s.read("after replayed POST"), batchA, aID, 2, []int64{*initial.SnapshotID, aID}))
	})
	t.Run("transaction conflict replay", func(t *testing.T) {
		s := newScenario(t, "s6_tx_replay")
		initial := s.seed()
		bID := s.stage(batchB)
		proxy := newCommitProxy(t, passThrough, false, nil)
		cat := s.publisher(proxy.catalogURL).Catalog
		base, err := cat.LoadTable(s.ctx, s.ident)
		must(t, err)
		tx := base.NewTransaction()
		must(t, tx.SetProperties(iceberg.Properties{"publish.replay-probe": "true"}))
		must(t, expectRun(s.run(s.publishCmd("", batchB)), lab.Published, 0))
		committed, err := tx.Commit(s.ctx)
		t.Logf("SetProperties Transaction.Commit: %T %v", err, err)
		must(t, err)
		if committed.Properties()["publish.replay-probe"] != "true" {
			t.Fatal("transaction did not apply the property on the fresh head")
		}
		proxy.requireStatuses(t, 409, 200)
		must(t, expectView(s.read("after transaction replay"), batchB, bID, 2, []int64{*initial.SnapshotID, bID}))
	})
	t.Run("transaction pinned ReplaceBranch", func(t *testing.T) {
		s := newScenario(t, "s6_tx_pinned")
		initial := s.seed()
		aID, bID := s.stage(batchA), s.stage(batchB)
		proxy := newCommitProxy(t, passThrough, true, nil)
		cat := s.publisher(proxy.catalogURL).Catalog
		base, err := cat.LoadTable(s.ctx, s.ident)
		must(t, err)
		tx := base.NewTransaction()
		must(t, tx.ReplaceBranch(table.MainBranch, aID))
		must(t, expectRun(s.run(s.publishCmd("", batchB)), lab.Published, 0))
		_, err = tx.Commit(s.ctx)
		recordError(t, err)
		if !errors.Is(err, table.ErrCommitFailed) {
			t.Fatalf("pinned ReplaceBranch expected conflict, got %v", err)
		}
		proxy.requireStatuses(t, 409)
		must(t, expectView(s.read("after pinned transaction conflict"), batchB, bID, 3, []int64{*initial.SnapshotID, bID}))
	})
}

func TestScenarioRejectedCommit(t *testing.T) {
	s := newScenario(t, "rejected")
	prior := s.seed()
	id := s.stage(batchA)
	proxy := newCommitProxy(t, rejectBeforeForward, true, nil)
	result := s.run(s.publishCmd(proxy.catalogURL, batchA))
	must(t, expectRun(result, lab.Failed, 1))
	proxy.requireStatuses(t)
	must(t, expectView(s.read("definite rejection"), seed, *prior.SnapshotID, 2, prior.MainLog))

	p := s.publisher("")
	base, err := p.Catalog.LoadTable(s.ctx, s.ident)
	must(t, err)
	raw := newCommitProxy(t, rejectBeforeForward, true, nil)
	err = s.rawCommit(s.ctx, s.publisher(raw.catalogURL).Catalog.(*rest.Catalog), base, id)
	recordError(t, err)
	if !errors.Is(err, table.ErrCommitRejected) || !errors.Is(err, rest.ErrBadRequest) {
		t.Fatalf("rejected commit did not wrap both sentinels: %v", err)
	}
	raw.requireStatuses(t)
	must(t, expectView(s.read("definite rejection raw API"), seed, *prior.SnapshotID, 2, prior.MainLog))
}

func (s scenario) rawCommit(ctx context.Context, cat *rest.Catalog, base *table.Table, id int64) error {
	head := base.CurrentSnapshot().SnapshotID
	_, _, err := cat.CommitTable(ctx, s.ident,
		[]table.Requirement{table.AssertTableUUID(base.Metadata().TableUUID()), table.AssertRefSnapshotID(table.MainBranch, &head)},
		[]table.Update{table.NewSetSnapshotRefUpdate(table.MainBranch, id, table.BranchRef, 0, 0, 0)},
	)
	return err
}

func recordError(t *testing.T, err error) {
	t.Helper()
	t.Logf("commit returned %T %q; is REST conflict=%t, table conflict=%t, unknown=%t, EOF=%t, deadline=%t",
		err, err, errors.Is(err, rest.ErrCommitFailed), errors.Is(err, table.ErrCommitFailed),
		errors.Is(err, rest.ErrCommitStateUnknown), errors.Is(err, io.EOF), errors.Is(err, context.DeadlineExceeded))
	for inner := errors.Unwrap(err); inner != nil; inner = errors.Unwrap(inner) {
		t.Logf("unwrap: %T %q", inner, inner)
	}
}
