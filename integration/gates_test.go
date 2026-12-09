package integration_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/apache/iceberg-go/table"

	"github.com/AndreaBozzo/publish-barrier/internal/lab"
)

func (s scenario) realPublish(batch lab.Batch, args ...string) *exec.Cmd {
	s.t.Helper()
	flags := []string{"-run-id", batch.RunID, "-batch-seq", strconv.FormatInt(batch.Seq, 10),
		"-rows", strconv.Itoa(batch.Rows), "-bad-batch", batch.Bad}
	return s.cmd("publish", "", append(flags, args...)...)
}

func (s scenario) realReceipt(batch lab.Batch, ids map[string]int64, evidenceName string) string {
	s.t.Helper()
	dir := s.t.TempDir()
	path := filepath.Join(dir, "receipt.json")
	var manifests []string
	for _, ident := range lab.TableIdentifiers(s.ident[0], len(ids) == 2) {
		name := ident[len(ident)-1]
		id := ids[s.ident[0]+"."+name]
		outDir := filepath.Join(dir, name)
		cmd := s.cmd("export", "", "-table", name, "-run-id", batch.RunID,
			"-snapshot-id", strconv.FormatInt(id, 10), "-out", outDir)
		out, err := cmd.CombinedOutput()
		if err != nil {
			s.t.Fatalf("export: %v\n%s", err, out)
		}
		s.t.Logf("export: %s", out)
		manifests = append(manifests, filepath.Join(outDir, "manifest.json"))
	}
	out, err := lab.RunGates(s.ctx, path, manifests)
	s.t.Logf("real gates:\n%s", out)
	must(s.t, err)
	if root := os.Getenv("PUBBAR_GATE_EVIDENCE"); root != "" && evidenceName != "" {
		dest := filepath.Join(root, evidenceName)
		must(s.t, os.CopyFS(dest, os.DirFS(dir)))
	}
	return path
}

func (s scenario) requireReceiptRecorded(ident table.Identifier, runID, path string, id int64) {
	s.t.Helper()
	cat := s.publisher("").Catalog
	tbl, err := cat.LoadTable(s.ctx, ident)
	must(s.t, err)
	var stored struct {
		SnapshotID int64            `json:"snapshot_id"`
		ReceiptSHA string           `json:"receipt_sha256"`
		Evidence   lab.GateEvidence `json:"evidence"`
	}
	body, err := os.ReadFile(path)
	must(s.t, err)
	value := tbl.Metadata().Properties()["publish.run."+runID]
	must(s.t, json.Unmarshal([]byte(value), &stored))
	digest := fmt.Sprintf("%x", sha256.Sum256(body))
	if stored.SnapshotID != id || stored.Evidence.SnapshotID != id || stored.ReceiptSHA != digest ||
		stored.Evidence.Dataprof.SHA256 == "" || stored.Evidence.DBT.SHA256 == "" || stored.Evidence.Parquet.SHA256 == "" {
		s.t.Fatalf("catalog receipt = %s, expected snapshot %d and receipt hash %s", value, id, digest)
	}
	s.t.Logf("catalog receipt %s.%s: %s", ident[0], ident[1], value)
}

func TestScenarioS7BoundGates(t *testing.T) {
	s := newScenario(t, "s7")
	prior := s.seed()
	checkPrior := func(label string, snapshots int) {
		must(t, expectView(s.read(label), seed, *prior.SnapshotID, snapshots, prior.MainLog))
	}
	stage := func(batch lab.Batch) map[string]int64 {
		result := s.run(s.realPublish(batch, "-stage-only"))
		must(t, expectRun(result, lab.Staged, 7))
		return result.Snapshots
	}
	publish := func(batch lab.Batch, receipt, outcome string, exit int) runResult {
		result := s.run(s.realPublish(batch, "-receipt", receipt))
		must(t, expectRun(result, outcome, exit))
		return result
	}

	good := stage(batchA)
	path := s.realReceipt(batchA, good, "pass")
	other := stage(batchB)
	publish(batchB, path, lab.GateUnbound, 8)
	checkPrior("S7 foreign receipt", 3)
	body, err := os.ReadFile(path)
	must(t, err)
	var foreign struct {
		RunID  string             `json:"run_id"`
		Tables []lab.GateEvidence `json:"tables"`
	}
	must(t, json.Unmarshal(body, &foreign))
	foreign.RunID, foreign.Tables[0].RunID = batchB.RunID, batchB.RunID
	foreign.Tables[0].RowCount = int64(batchB.Rows)
	wrongID := filepath.Join(filepath.Dir(path), "wrong-id.json")
	encoded, err := json.Marshal(foreign)
	must(t, err)
	must(t, os.WriteFile(wrongID, encoded, 0644))
	result := publish(batchB, wrongID, lab.GateUnbound, 8)
	if result.Error != fmt.Sprintf("%s.orders: receipt does not match staged snapshot %d", s.ident[0], other[s.ident[0]+".orders"]) {
		t.Fatal(result.Error)
	}
	checkPrior("S7 mismatched snapshot ID", 3)

	for _, artifact := range []string{"dataprof.json", "run_results.json", "snapshot.parquet"} {
		file := filepath.Join(filepath.Dir(path), "orders", artifact)
		before, err := os.ReadFile(file)
		must(t, err)
		must(t, os.WriteFile(file, append(before, '\n'), 0644))
		publish(batchA, path, lab.GateUnbound, 8)
		checkPrior("S7 tampered "+artifact, 3)
		must(t, os.WriteFile(file, before, 0644))
	}
	for i, tool := range []string{"dataprof", "dbt"} {
		batch := lab.Batch{RunID: "bad-" + tool, Seq: int64(3 + i), Rows: 3, Bad: tool}
		failed := s.realReceipt(batch, stage(batch), "fail-"+tool)
		publish(batch, failed, lab.GateFailed, 3)
		checkPrior("S7 "+tool+" failed", 4+i)
	}

	id := good[s.ident[0]+".orders"]
	publish(batchA, path, lab.Published, 0)
	must(t, expectView(s.read("S7 gates passed"), batchA, id, 5, []int64{*prior.SnapshotID, id}))
	s.requireReceiptRecorded(s.ident, batchA.RunID, path, id)
}
