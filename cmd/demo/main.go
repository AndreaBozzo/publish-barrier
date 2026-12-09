// Command demo runs one write-audit-publish cycle end to end: stage a
// synthetic batch, export the staged snapshots, run the dataprof and dbt
// gates on the export, publish with the receipt, and read main back.
//
// Run it from the repository root with the local stack up. Each run uses a
// fresh namespace unless -namespace is given; artifacts go to out/<namespace>.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AndreaBozzo/publish-barrier/internal/lab"
)

func main() {
	outcome, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, "demo:", err)
		os.Exit(1)
	}
	os.Exit(lab.ExitCode(outcome))
}

func run() (string, error) {
	namespace := flag.String("namespace", "", "table namespace (default: a fresh demo_<time> namespace)")
	multi := flag.Bool("multi", true, "publish orders and order_lines together")
	bad := flag.String("bad-batch", "", "stage a batch that fails the dataprof or dbt gate")
	rows := flag.Int("rows", 3, "synthetic rows to stage")
	runID := flag.String("run-id", "run1", "stable run identifier")
	seq := flag.Int64("batch-seq", 1, "source watermark of this batch")
	flag.Parse()
	if flag.NArg() != 0 {
		return "", errors.New("unexpected arguments")
	}
	if *namespace == "" {
		*namespace = "demo_" + time.Now().Format("20060102_150405")
	}
	batch := lab.Batch{RunID: *runID, Seq: *seq, Rows: *rows, Bad: *bad}
	if err := batch.Validate(); err != nil {
		return "", err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	config := lab.Defaults()
	if err := config.Bootstrap(ctx); err != nil {
		return "", fmt.Errorf("bootstrap (is the stack up?): %w", err)
	}
	cat, err := config.Open(ctx)
	if err != nil {
		return "", err
	}
	out := filepath.Join("out", *namespace)
	idents := lab.TableIdentifiers(*namespace, *multi)
	p := lab.Publisher{Catalog: cat, CommitTimeout: 10 * time.Second}

	var manifests []string
	for _, ident := range idents {
		if err := lab.EnsureTable(ctx, cat, ident); err != nil {
			return "", err
		}
		p.Ident = ident
		id, err := p.Stage(ctx, batch)
		if err != nil {
			return "", fmt.Errorf("stage %s: %w", strings.Join(ident, "."), err)
		}
		name := ident[len(ident)-1]
		dir := filepath.Join(out, name)
		if _, err := lab.ExportSnapshot(ctx, cat, ident, batch.RunID, id, dir); err != nil {
			return "", fmt.Errorf("export %s: %w", name, err)
		}
		fmt.Fprintf(os.Stderr, "staged   %s.%s snapshot %d, exported to %s\n", *namespace, name, id, dir)
		manifests = append(manifests, filepath.Join(dir, "manifest.json"))
	}

	receipt := filepath.Join(out, "receipt.json")
	fmt.Fprintln(os.Stderr, "gates    running dataprof and dbt (first run downloads them)")
	if log, err := lab.RunGates(ctx, receipt, manifests); err != nil {
		os.Stderr.Write(log)
		return "", fmt.Errorf("gates: %w", err)
	}

	result := p.PublishStaged(ctx, batch, idents, receipt)
	fmt.Fprintf(os.Stderr, "publish  %s\n", result.Outcome)
	if result.Outcome == lab.Failed {
		return result.Outcome, errors.New(result.Error)
	}

	readings, err := lab.ReadGroup(ctx, cat, idents)
	if err != nil {
		return "", err
	}
	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(result); err != nil {
		return "", err
	}
	if err := enc.Encode(readings); err != nil {
		return "", err
	}
	return result.Outcome, nil
}
