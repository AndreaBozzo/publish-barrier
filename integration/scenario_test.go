package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"

	"github.com/AndreaBozzo/publish-barrier/internal/lab"
)

var (
	buildOnce   sync.Once
	executables string
	buildErr    error
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type scenario struct {
	t      *testing.T
	ctx    context.Context
	config lab.Config
	ident  table.Identifier
}

func newScenario(t *testing.T, name string) scenario {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	config := lab.Defaults()
	must(t, config.Bootstrap(ctx))
	cat, err := config.Open(ctx)
	must(t, err)
	ident := table.Identifier{fmt.Sprintf("%s_%x", name, time.Now().UnixNano()), "orders"}
	must(t, lab.EnsureTable(ctx, cat, ident))
	return scenario{t: t, ctx: ctx, config: config, ident: ident}
}

func (s scenario) publisher(catalogURL string) lab.Publisher {
	s.t.Helper()
	config := s.config
	if catalogURL != "" {
		config.CatalogURL = catalogURL
	}
	cat, err := config.Open(s.ctx)
	must(s.t, err)
	return lab.Publisher{Catalog: cat, Ident: s.ident, CommitTimeout: 10 * time.Second}
}

func (s scenario) cmd(binary, catalogURL string, args ...string) *exec.Cmd {
	s.t.Helper()
	buildOnce.Do(func() {
		executables, buildErr = os.MkdirTemp("", "publish-barrier-cli-")
		if buildErr != nil {
			return
		}
		cmd := exec.CommandContext(s.ctx, "go", "build", "-o", executables+string(os.PathSeparator), "./cmd/...")
		if out, err := cmd.CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("build CLI: %w\n%s", err, out)
		}
	})
	must(s.t, buildErr)
	if runtime.GOOS == "windows" {
		binary += ".exe"
	}
	if catalogURL == "" {
		catalogURL = s.config.CatalogURL
	}
	cmd := exec.CommandContext(s.ctx, filepath.Join(executables, binary), append([]string{"-namespace", s.ident[0]}, args...)...)
	cmd.Env = append(os.Environ(), "PUBBAR_CATALOG_URL="+catalogURL, "PUBBAR_MANAGEMENT_URL="+s.config.ManagementURL)
	return cmd
}

// TestMain runs from the repository root, where the CLIs, gates/ and
// testdata/ live, and removes the temporary folder of built CLIs afterwards.
func TestMain(m *testing.M) {
	if err := os.Chdir(".."); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	if executables != "" {
		_ = os.RemoveAll(executables)
	}
	os.Exit(code)
}

func (s scenario) publishCmd(catalogURL string, batch lab.Batch, args ...string) *exec.Cmd {
	batchArgs := []string{"-fixtures", "-run-id", batch.RunID, "-batch-seq", strconv.FormatInt(batch.Seq, 10), "-rows", strconv.Itoa(batch.Rows)}
	return s.cmd("publish", catalogURL, append(batchArgs, args...)...)
}

type runResult struct {
	lab.Result
	exit int
}

func (s scenario) run(cmd *exec.Cmd) runResult {
	s.t.Helper()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	var result runResult
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			s.t.Fatal(err)
		}
		result.exit = exit.ExitCode()
	}
	s.t.Logf("publisher exit %d: %s", result.exit, bytes.TrimSpace(out))
	if err := json.Unmarshal(out, &result.Result); err != nil {
		s.t.Fatalf("decode publisher: %v\nstdout: %s\nstderr: %s", err, out, stderr.String())
	}
	return result
}

func (s scenario) read(label string, args ...string) lab.Reading {
	s.t.Helper()
	var reading lab.Reading
	s.readJSON(label, &reading, args...)
	return reading
}

func (s scenario) readJSON(label string, reading any, args ...string) {
	s.t.Helper()
	cmd := s.cmd("read", "", args...)
	out, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			s.t.Fatalf("reader %q: %v: %s", label, err, exit.Stderr)
		}
		s.t.Fatal(err)
	}
	s.t.Logf("reader [%s] %s", label, bytes.TrimSpace(out))
	must(s.t, json.Unmarshal(out, reading))
	if path := os.Getenv("PUBBAR_READER_EVIDENCE"); path != "" {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		must(s.t, err)
		_, err = f.Write(out)
		closeErr := f.Close()
		must(s.t, errors.Join(err, closeErr))
	}
}

var (
	seed   = lab.Batch{RunID: "previous", Seq: 0, Rows: 2}
	batchA = lab.Batch{RunID: "A", Seq: 1, Rows: 3}
	batchB = lab.Batch{RunID: "B", Seq: 2, Rows: 5}
)

func (s scenario) seed() lab.Reading {
	s.t.Helper()
	must(s.t, expectRun(s.run(s.publishCmd("", seed)), lab.Published, 0))
	r := s.read("seed")
	must(s.t, expectView(r, seed, *r.SnapshotID, 1, []int64{*r.SnapshotID}))
	return r
}

func (s scenario) stage(batch lab.Batch) int64 {
	s.t.Helper()
	result := s.run(s.publishCmd("", batch, "-stage-only"))
	must(s.t, expectRun(result, lab.Staged, 7))
	if result.SnapshotID == nil {
		s.t.Fatal("stage omitted the snapshot ID")
	}
	return *result.SnapshotID
}

func expectRun(result runResult, outcome string, exit int) error {
	if result.Outcome != outcome || result.exit != exit {
		return fmt.Errorf("publisher = %s/%d, want %s/%d (%s)", result.Outcome, result.exit, outcome, exit, result.Error)
	}
	return nil
}

func expectView(got lab.Reading, batch lab.Batch, id int64, snapshots int, log []int64) error {
	if got.SnapshotID == nil || *got.SnapshotID != id || got.RowCount != int64(batch.Rows) ||
		!slices.Equal(got.BatchIDs, []string{batch.RunID}) || got.SnapshotCount != snapshots || !slices.Equal(got.MainLog, log) {
		return fmt.Errorf("reader = %+v, want snapshot %d, rows %d, batch %q, %d snapshots and main log %v",
			got, id, batch.Rows, batch.RunID, snapshots, log)
	}
	return nil
}

func requireSameView(t *testing.T, before, after lab.Reading) {
	t.Helper()
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("reader changed: before %+v, after %+v", before, after)
	}
}

func TestScenarioS1Gate(t *testing.T) {
	s := newScenario(t, "s1")
	before := s.seed()
	for _, trial := range []struct {
		name    string
		args    []string
		outcome string
		exit    int
	}{
		{"inconclusive", []string{"-verdict", "testdata/verdict-inconclusive.json"}, lab.GateInconclusive, 4},
		{"dataprof fail", []string{"-verdict", "testdata/verdict-fail.json"}, lab.GateFailed, 3},
		{"dbt fail", []string{"-dbt", "testdata/run_results-fail.json"}, lab.GateFailed, 3},
	} {
		must(t, expectRun(s.run(s.publishCmd("", batchA, trial.args...)), trial.outcome, trial.exit))
		must(t, expectView(s.read(trial.name), seed, *before.SnapshotID, 2, before.MainLog))
	}
}

type lostAck struct {
	result           runResult
	reading          lab.Reading
	seedID, stagedID int64
}

func exerciseLostAck(t *testing.T, name string, mode fault, control lab.Control) lostAck {
	t.Helper()
	s := newScenario(t, name)
	before := s.seed()
	staged := s.stage(batchA)
	must(t, expectView(s.read("after staging"), seed, *before.SnapshotID, 2, before.MainLog))
	proxy := newCommitProxy(t, mode, true, nil)
	result := s.run(s.publishCmd(proxy.catalogURL, batchA, "-control", string(control)))
	after := s.read("after lost acknowledgement")
	proxy.requireStatuses(t, 200)
	return lostAck{result, after, *before.SnapshotID, staged}
}

func (a lostAck) verdict() error {
	return errors.Join(expectRun(a.result, lab.AlreadyPublished, 6),
		expectView(a.reading, batchA, a.stagedID, 2, []int64{a.seedID, a.stagedID}))
}

func TestScenarioS2LostAcknowledgement(t *testing.T) {
	t.Run("504", func(t *testing.T) {
		must(t, exerciseLostAck(t, "s2_504", gatewayTimeout, "").verdict())
	})
	t.Run("closed", func(t *testing.T) {
		must(t, exerciseLostAck(t, "s2_closed", dropConnection, "").verdict())
	})
	t.Run("commit deadline", func(t *testing.T) {
		s := newScenario(t, "s2_deadline")
		initial := s.seed()
		aID := s.stage(batchA)
		proxy := newCommitProxy(t, holdResponse, true, nil)
		p := s.publisher(proxy.catalogURL)
		p.CommitTimeout = 3 * time.Second
		result := p.Publish(s.ctx, batchA, aID)
		if result.Outcome != lab.AlreadyPublished {
			t.Fatalf("publisher after deadline: %+v", result)
		}
		t.Logf("publisher after deadline: %s", result.Outcome)
		proxy.requireStatuses(t, 200)
		must(t, expectView(s.read("after publish deadline"), batchA, aID, 2, []int64{*initial.SnapshotID, aID}))
	})
	t.Run("504 before forwarding", func(t *testing.T) {
		s := newScenario(t, "s2_before")
		initial := s.seed()
		aID := s.stage(batchA)
		proxy := newCommitProxy(t, timeoutBeforeForward, true, nil)
		must(t, expectRun(s.run(s.publishCmd(proxy.catalogURL, batchA)), lab.Published, 0))
		proxy.requireStatuses(t, 200)
		proxy.mu.Lock()
		preempted := proxy.preempted
		proxy.mu.Unlock()
		if !preempted {
			t.Fatal("proxy did not generate the first 504")
		}
		must(t, expectView(s.read("after retry of unforwarded commit"), batchA, aID, 2, []int64{*initial.SnapshotID, aID}))
	})
	t.Run("newer publish before reload", func(t *testing.T) {
		s := newScenario(t, "s2_history")
		initial := s.seed()
		aID, bID := s.stage(batchA), s.stage(batchB)
		direct := s.publisher("")
		proxy := newCommitProxy(t, gatewayTimeout, true, func() error {
			result := direct.Publish(s.ctx, batchB, bID)
			if result.Outcome != lab.Published {
				return fmt.Errorf("publish B while withholding A's response: %+v", result)
			}
			return nil
		})
		result := s.run(s.publishCmd(proxy.catalogURL, batchA))
		must(t, expectRun(result, lab.Superseded, 2))
		if result.EverOnMain == nil || !*result.EverOnMain {
			t.Fatal("recovery missed A's earlier publication")
		}
		proxy.requireStatuses(t, 200)
		must(t, expectView(s.read("after B overtook unacknowledged A"), batchB, bID, 3, []int64{*initial.SnapshotID, aID, bID}))
	})
}

func TestScenarioS3Crash(t *testing.T) {
	s := newScenario(t, "s3")
	before := s.seed()
	staged := s.stage(batchA)
	proxy := newCommitProxy(t, holdResponse, true, nil)
	s.killAfterApply(proxy, s.publishCmd(proxy.catalogURL, batchA))
	proxy.requireStatuses(t, 200)
	afterCrash := s.read("after kill, before restart")
	must(t, expectView(afterCrash, batchA, staged, 2, []int64{*before.SnapshotID, staged}))
	must(t, expectRun(s.run(s.publishCmd("", batchA)), lab.AlreadyPublished, 6))
	requireSameView(t, afterCrash, s.read("after restart"))
}

func (s scenario) killAfterApply(proxy *commitProxy, child *exec.Cmd) {
	s.t.Helper()
	t := s.t
	var stdout, stderr bytes.Buffer
	child.Stdout, child.Stderr = &stdout, &stderr
	must(t, child.Start())
	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = child.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		select {
		case <-done:
		default:
			_ = child.Process.Kill()
			<-done
		}
	})
	select {
	case <-proxy.applied:
	case <-done:
		t.Fatalf("child exited before the proxy saw a commit: %v, stdout %q, stderr %q", waitErr, stdout.String(), stderr.String())
	case <-s.ctx.Done():
		t.Fatal("proxy did not see Lakekeeper apply the publish")
	}
	must(t, child.Process.Kill())
	<-done
	if waitErr == nil || stdout.Len() != 0 {
		t.Fatalf("child did not die before its response: wait %v, stdout %q, stderr %q", waitErr, stdout.String(), stderr.String())
	}
}

type reverseOrder struct {
	result           runResult
	reading          lab.Reading
	seedID, aID, bID int64
}

func exerciseReverseOrder(t *testing.T, name string, raced bool, control lab.Control) reverseOrder {
	t.Helper()
	s := newScenario(t, name)
	initial := s.seed()
	aID, bID := s.stage(batchA), s.stage(batchB)
	must(t, expectView(s.read("after staging A and B"), seed, *initial.SnapshotID, 3, initial.MainLog))
	publishB := func() {
		t.Helper()
		must(t, expectRun(s.run(s.publishCmd("", batchB)), lab.Published, 0))
		must(t, expectView(s.read("B published"), batchB, bID, 3, []int64{*initial.SnapshotID, bID}))
	}
	var result runResult
	if raced {
		proxy := newCommitProxy(t, passThrough, true, nil)
		p := s.publisher(proxy.catalogURL)
		p.Control = control
		p.BeforeCommit = func(context.Context) error {
			publishB()
			return nil
		}
		// B's separate process commits while A is parked in its pre-commit hook.
		got := p.Publish(s.ctx, batchA, aID)
		body, err := json.Marshal(got)
		must(t, err)
		t.Logf("publisher A after race: %s", body)
		result = runResult{Result: got, exit: -1}
		if control == lab.NoMainRequirement {
			proxy.requireStatuses(t, 200)
		} else {
			proxy.requireStatuses(t, 409)
		}
	} else {
		publishB()
		result = s.run(s.publishCmd("", batchA, "-control", string(control)))
	}
	return reverseOrder{result, s.read("after A attempted"), *initial.SnapshotID, aID, bID}
}

func (r reverseOrder) verdict() error {
	viewErr := expectView(r.reading, batchB, r.bID, 3, []int64{r.seedID, r.bID})
	if r.result.Outcome != lab.Superseded {
		return errors.Join(viewErr, fmt.Errorf("A returned %s, want superseded", r.result.Outcome))
	}
	if r.result.exit != -1 && r.result.exit != 2 {
		return errors.Join(viewErr, fmt.Errorf("A exited with %d, want 2", r.result.exit))
	}
	if r.result.EverOnMain == nil || *r.result.EverOnMain {
		return errors.Join(viewErr, errors.New("A should be reported as never visible on main"))
	}
	return viewErr
}

func TestScenarioS4ReverseOrder(t *testing.T) {
	t.Run("B then A", func(t *testing.T) {
		must(t, exerciseReverseOrder(t, "s4_ordered", false, "").verdict())
	})
	t.Run("race with 409", func(t *testing.T) {
		must(t, exerciseReverseOrder(t, "s4_race", true, "").verdict())
	})
	t.Run("published before supersession", func(t *testing.T) {
		s := newScenario(t, "s4_history")
		initial := s.seed()
		aID, bID := s.stage(batchA), s.stage(batchB)
		must(t, expectRun(s.run(s.publishCmd("", batchA)), lab.Published, 0))
		must(t, expectRun(s.run(s.publishCmd("", batchB)), lab.Published, 0))
		before := s.read("B after A")
		must(t, expectView(before, batchB, bID, 3, []int64{*initial.SnapshotID, aID, bID}))
		got := s.run(s.publishCmd("", batchA))
		must(t, expectRun(got, lab.Superseded, 2))
		if got.EverOnMain == nil || !*got.EverOnMain {
			t.Fatal("A should be reported as previously visible")
		}
		requireSameView(t, before, s.read("after A repeated"))
	})
}

func TestScenarioS5Controls(t *testing.T) {
	for _, trial := range []struct {
		name    string
		control lab.Control
		raced   bool
	}{
		{"no main requirement", lab.NoMainRequirement, true},
		{"no batch sequence guard", lab.NoBatchSeq, false},
	} {
		t.Run(trial.name, func(t *testing.T) {
			r := exerciseReverseOrder(t, "s5_"+string(trial.control), trial.raced, trial.control)
			if r.result.Outcome != lab.Published || (!trial.raced && r.result.exit != 0) {
				t.Fatalf("control did not publish A: %+v", r.result)
			}
			must(t, expectView(r.reading, batchA, r.aID, 3, []int64{r.seedID, r.bID, r.aID}))
			requireControlFailure(t, r.verdict())
		})
	}
	t.Run("no recovery", func(t *testing.T) {
		a := exerciseLostAck(t, "s5_no_recovery", gatewayTimeout, lab.NoRecovery)
		must(t, expectRun(a.result, lab.Failed, 1))
		must(t, expectView(a.reading, batchA, a.stagedID, 2, []int64{a.seedID, a.stagedID}))
		requireControlFailure(t, a.verdict())
	})
}

func requireControlFailure(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("control unexpectedly passed the full publisher's scenario")
	}
	t.Logf("control failed the full publisher's scenario as expected: %v", err)
}
