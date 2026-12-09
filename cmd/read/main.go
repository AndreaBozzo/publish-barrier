package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/apache/iceberg-go/table"

	"github.com/AndreaBozzo/publish-barrier/internal/lab"
)

func main() {
	namespace := flag.String("namespace", "demo", "table namespace")
	name := flag.String("table", "orders", "table name for a single-table read")
	multi := flag.Bool("multi", false, "read the orders and order_lines publish group")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := run(ctx, *namespace, *name, *multi); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, namespace, name string, multi bool) error {
	cat, err := lab.Defaults().Open(ctx)
	if err != nil {
		return err
	}
	if multi {
		result, err := lab.ReadGroup(ctx, cat, lab.TableIdentifiers(namespace, true))
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	result, err := lab.ReadMain(ctx, cat, table.Identifier{namespace, name})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
