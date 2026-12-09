package lab

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

func CheckGate(verdictPath, dbtPath string) (string, error) {
	var verdict struct {
		Verdict string `json:"verdict"`
	}
	if err := readJSON(verdictPath, &verdict); err != nil {
		return "", err
	}
	switch verdict.Verdict {
	case "fail":
		return GateFailed, nil
	case "inconclusive":
		return GateInconclusive, nil
	case "pass":
	default:
		return "", fmt.Errorf("invalid dataprof verdict %q", verdict.Verdict)
	}

	var dbt struct {
		Results []struct {
			Status string `json:"status"`
		} `json:"results"`
	}
	if err := readJSON(dbtPath, &dbt); err != nil {
		return "", err
	}
	if len(dbt.Results) == 0 {
		return "", errors.New("dbt run_results must contain at least one result")
	}
	for _, result := range dbt.Results {
		if result.Status != "success" {
			return GateFailed, nil
		}
	}
	return "", nil
}

func readJSON(path string, value any) error {
	body, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, value); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}
