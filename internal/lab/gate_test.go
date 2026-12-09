package lab

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestFixtureGates(t *testing.T) {
	for _, test := range []struct {
		profile, dbt, want string
	}{
		{"verdict-pass.json", "run_results.json", ""},
		{"verdict-inconclusive.json", "run_results.json", GateInconclusive},
		{"verdict-fail.json", "run_results.json", GateFailed},
		{"verdict-pass.json", "run_results-fail.json", GateFailed},
	} {
		t.Run(test.profile+"/"+test.dbt, func(t *testing.T) {
			dir := filepath.Join("..", "..", "testdata")
			got, err := CheckGate(filepath.Join(dir, test.profile), filepath.Join(dir, test.dbt))
			if err != nil || got != test.want {
				t.Fatalf("gate = %q, %v, want %q", got, err, test.want)
			}
		})
	}
}

func TestReceiptBinding(t *testing.T) {
	for _, target := range []string{"snapshot", "parquet", "dataprof", "dbt"} {
		t.Run(target, func(t *testing.T) {
			dir := t.TempDir()
			write := func(name, value string) FileDigest {
				t.Helper()
				if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0644); err != nil {
					t.Fatal(err)
				}
				return FileDigest{Path: name, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(value)))}
			}
			parquet := write("snapshot.parquet", "exported bytes")
			profile := write("dataprof.json", `{"verdict":"pass"}`)
			dbt := write("run_results.json", `{"results":[
				{"unique_id":"test.publish_gate.order_id_not_null","status":"pass"},
				{"unique_id":"test.publish_gate.order_id_unique","status":"pass"},
				{"unique_id":"test.publish_gate.amount_in_range","status":"pass"}]}`)
			stage := Manifest{Table: "demo.orders", TableUUID: "table-uuid", RunID: "A", SnapshotID: 7, RowCount: 3}
			evidence := GateEvidence{Manifest: stage, Dataprof: profile, DBT: dbt}
			evidence.Parquet = parquet
			switch target {
			case "snapshot":
				evidence.SnapshotID++
			case "parquet":
				evidence.Parquet.SHA256 = "stale hash"
			case "dataprof":
				evidence.Dataprof.SHA256 = "stale hash"
			case "dbt":
				evidence.DBT.SHA256 = "stale hash"
			}
			body, err := json.Marshal(map[string]any{"run_id": stage.RunID, "tables": []GateEvidence{evidence}})
			if err != nil {
				t.Fatal(err)
			}
			receipt := write("receipt.json", string(body))
			outcome, _, err := verifyReceipt(filepath.Join(dir, receipt.Path), []Manifest{stage})
			if err == nil || outcome != GateUnbound {
				t.Fatalf("%s guard returned %q, %v, want %q", target, outcome, err, GateUnbound)
			}
		})
	}
}
