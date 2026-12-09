package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/apache/iceberg-go/table"

	"github.com/AndreaBozzo/publish-barrier/internal/lab"
)

func main() {
	namespace := flag.String("namespace", "demo", "table namespace")
	name := flag.String("table", "orders", "table name")
	runID := flag.String("run-id", "", "stable run identifier")
	snapshot := flag.Int64("snapshot-id", 0, "Iceberg snapshot ID to scan")
	out := flag.String("out", "", "output directory for snapshot.parquet and manifest.json")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := run(ctx, *namespace, *name, *runID, *snapshot, *out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, namespace, name, runID string, snapshot int64, out string) error {
	if flag.NArg() != 0 || namespace == "" || name == "" || runID == "" || snapshot <= 0 || out == "" {
		return errors.New("need namespace, table, run ID, snapshot ID and output directory")
	}
	cat, err := lab.Defaults().Open(ctx)
	if err != nil {
		return err
	}
	result, err := lab.ExportSnapshot(ctx, cat, table.Identifier{namespace, name}, runID, snapshot, out)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
