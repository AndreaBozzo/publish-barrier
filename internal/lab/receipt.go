package lab

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type GateEvidence struct {
	Manifest
	Dataprof FileDigest `json:"dataprof"`
	DBT      FileDigest `json:"dbt"`
}

type verifiedReceipt struct {
	digest  string
	byTable map[string]*GateEvidence
}

func verifyReceipt(path string, stages []Manifest) (string, *verifiedReceipt, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return GateUnbound, nil, fmt.Errorf("read gate receipt: %w", err)
	}
	var receipt struct {
		RunID  string         `json:"run_id"`
		Tables []GateEvidence `json:"tables"`
	}
	if err := json.Unmarshal(body, &receipt); err != nil {
		return GateUnbound, nil, err
	}
	if receipt.RunID != stages[0].RunID || len(receipt.Tables) != len(stages) {
		return GateUnbound, nil, errors.New("receipt belongs to a different run or table group")
	}
	digest := sha256.Sum256(body)
	checked := &verifiedReceipt{digest: hex.EncodeToString(digest[:]), byTable: make(map[string]*GateEvidence, len(stages))}
	for i := range receipt.Tables {
		entry := &receipt.Tables[i]
		if checked.byTable[entry.Table] != nil {
			return GateUnbound, nil, fmt.Errorf("duplicate receipt entry for %s", entry.Table)
		}
		checked.byTable[entry.Table] = entry
	}
	var verdict string
	for _, stage := range stages {
		entry := checked.byTable[stage.Table]
		if entry == nil || entry.TableUUID != stage.TableUUID || entry.RunID != stage.RunID ||
			entry.SnapshotID != stage.SnapshotID || entry.RowCount != stage.RowCount {
			return GateUnbound, nil, fmt.Errorf("%s: receipt does not match staged snapshot %d", stage.Table, stage.SnapshotID)
		}
		outcome, err := verifyEvidence(filepath.Dir(path), entry)
		if err != nil {
			return GateUnbound, nil, fmt.Errorf("%s: %w", stage.Table, err)
		}
		if outcome == GateFailed || verdict == "" {
			verdict = outcome
		}
	}
	return verdict, checked, nil
}

func verifyEvidence(dir string, entry *GateEvidence) (string, error) {
	parquet, err := os.Open(filepath.Join(dir, entry.Parquet.Path))
	if err != nil {
		return "", err
	}
	hash := sha256.New()
	_, copyErr := io.Copy(hash, parquet)
	if err := errors.Join(copyErr, parquet.Close()); err != nil {
		return "", err
	}
	if hex.EncodeToString(hash.Sum(nil)) != entry.Parquet.SHA256 {
		return "", errors.New("Parquet SHA-256 mismatch")
	}
	var profile struct {
		Verdict string `json:"verdict"`
	}
	if err := readArtifact(dir, entry.Dataprof, &profile); err != nil {
		return "", err
	}
	var dbt struct {
		Results []struct {
			ID     string `json:"unique_id"`
			Status string `json:"status"`
		} `json:"results"`
	}
	if err := readArtifact(dir, entry.DBT, &dbt); err != nil {
		return "", err
	}
	expected := map[string]bool{
		"test.publish_gate.order_id_not_null": false,
		"test.publish_gate.order_id_unique":   false,
		"test.publish_gate.amount_in_range":   false,
	}
	dbtPassed := true
	for _, test := range dbt.Results {
		if seen, ok := expected[test.ID]; !ok || seen {
			return "", fmt.Errorf("unexpected dbt test result %q", test.ID)
		}
		expected[test.ID] = true
		dbtPassed = dbtPassed && test.Status == "pass"
	}
	for id, present := range expected {
		if !present {
			return "", fmt.Errorf("missing dbt result %q", id)
		}
	}
	switch profile.Verdict {
	case "pass", "fail", "inconclusive":
	default:
		return "", fmt.Errorf("invalid dataprof verdict %q", profile.Verdict)
	}
	switch {
	case !dbtPassed || profile.Verdict == "fail":
		return GateFailed, nil
	case profile.Verdict == "inconclusive":
		return GateInconclusive, nil
	default:
		return "", nil
	}
}

func readArtifact(dir string, artifact FileDigest, result any) error {
	body, err := os.ReadFile(filepath.Join(dir, artifact.Path))
	if err != nil {
		return err
	}
	digest := sha256.Sum256(body)
	if hex.EncodeToString(digest[:]) != artifact.SHA256 {
		return fmt.Errorf("%s: SHA-256 mismatch", artifact.Path)
	}
	return json.Unmarshal(body, result)
}
