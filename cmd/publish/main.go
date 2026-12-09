package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"strings"
	"time"

	"github.com/AndreaBozzo/publish-barrier/internal/lab"
)

func main() {
	result := run(os.Args[1:])
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		os.Exit(1)
	}
	os.Exit(lab.ExitCode(result.Outcome))
}

func run(args []string) lab.Result {
	var batch lab.Batch
	flags := flag.NewFlagSet("publish", flag.ContinueOnError)
	flags.StringVar(&batch.RunID, "run-id", "", "stable run identifier")
	flags.Int64Var(&batch.Seq, "batch-seq", -1, "source watermark")
	flags.IntVar(&batch.Rows, "rows", 3, "synthetic rows to stage")
	flags.StringVar(&batch.Bad, "bad-batch", "", "inject a dataprof or dbt failure in the synthetic rows")
	namespace := flags.String("namespace", "demo", "table namespace")
	multi := flags.Bool("multi", false, "publish orders and order_lines together")
	receipt := flags.String("receipt", "", "gate receipt JSON for the staged run")
	fixtures := flags.Bool("fixtures", false, "use round 1 fixture gates")
	verdict := flags.String("verdict", "testdata/verdict-pass.json", "dataprof verdict JSON")
	dbt := flags.String("dbt", "testdata/run_results.json", "dbt run_results JSON")
	stageOnly := flags.Bool("stage-only", false, "stage the batch and leave main untouched")
	control := flags.String("control", "", "integration experiment control")
	if err := flags.Parse(args); err != nil {
		return batch.Error(err)
	}
	if flags.NArg() != 0 || *namespace == "" {
		return batch.Error(errors.New("expected flags and a nonempty namespace"))
	}
	if err := batch.Validate(); err != nil {
		return batch.Error(err)
	}
	var variation lab.Control
	switch lab.Control(*control) {
	case "", lab.NoMainRequirement, lab.NoBatchSeq, lab.NoRecovery, lab.NoLedger, lab.SplitCommit:
		variation = lab.Control(*control)
	default:
		return batch.Error(errors.New("unknown integration control"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	config := lab.Defaults()
	if err := config.Bootstrap(ctx); err != nil {
		return batch.Error(err)
	}
	cat, err := config.Open(ctx)
	if err != nil {
		return batch.Error(err)
	}
	idents := lab.TableIdentifiers(*namespace, *multi)
	p := lab.Publisher{Catalog: cat, CommitTimeout: 10 * time.Second, Control: variation}
	if !*stageOnly && !*fixtures {
		return p.PublishStaged(ctx, batch, idents, *receipt)
	}
	ids := make([]int64, len(idents))
	staged := batch.Result(lab.Staged)
	staged.Snapshots = make(map[string]int64, len(idents))
	for i, ident := range idents {
		if err := lab.EnsureTable(ctx, cat, ident); err != nil {
			return batch.Error(err)
		}
		p.Ident = ident
		id, err := p.Stage(ctx, batch)
		if err != nil {
			return batch.Error(err)
		}
		ids[i] = id
		staged.Snapshots[strings.Join(ident, ".")] = id
	}
	if len(ids) == 1 {
		staged.SnapshotID = &ids[0]
	}
	if *stageOnly {
		return staged
	}
	if outcome, err := lab.CheckGate(*verdict, *dbt); err != nil {
		return batch.Error(err)
	} else if outcome != "" {
		staged.Outcome = outcome
		return staged
	}
	return p.PublishFixtures(ctx, batch, idents, ids)
}
