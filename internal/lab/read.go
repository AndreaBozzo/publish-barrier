package lab

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

type Reading struct {
	Table         string   `json:"table"`
	SnapshotID    *int64   `json:"snapshot_id"`
	RowCount      int64    `json:"row_count"`
	BatchIDs      []string `json:"batch_ids"`
	SnapshotCount int      `json:"snapshot_count"`
	MainLog       []int64  `json:"main_snapshot_log"`
}

func ReadMain(ctx context.Context, cat catalog.Catalog, ident table.Identifier) (Reading, error) {
	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return Reading{}, err
	}
	return readTable(ctx, tbl, ident)
}

func ReadGroup(ctx context.Context, cat catalog.Catalog, idents []table.Identifier) ([]Reading, error) {
	tables, err := loadStableTables(ctx, cat, idents)
	if err != nil {
		return nil, err
	}
	readings := make([]Reading, 0, len(tables))
	for i, tbl := range tables {
		reading, err := readTable(ctx, tbl, idents[i])
		if err != nil {
			return nil, err
		}
		readings = append(readings, reading)
	}
	for _, reading := range readings[1:] {
		if !slices.Equal(reading.BatchIDs, readings[0].BatchIDs) {
			return nil, fmt.Errorf("publish group contains different batches")
		}
	}
	return readings, nil
}

func readTable(ctx context.Context, tbl *table.Table, ident table.Identifier) (Reading, error) {
	result := Reading{
		Table:         strings.Join(ident, "."),
		SnapshotID:    snapshotID(tbl.CurrentSnapshot()),
		BatchIDs:      []string{},
		SnapshotCount: len(tbl.Metadata().Snapshots()),
		MainLog:       []int64{},
	}
	for entry := range tbl.Metadata().SnapshotLogs() {
		result.MainLog = append(result.MainLog, entry.SnapshotID)
	}
	if result.SnapshotID == nil {
		return result, nil
	}
	_, records, err := tbl.Scan(table.WithSnapshotID(*result.SnapshotID), table.WithSelectedFields("batch_id")).ToArrowRecords(ctx)
	if err != nil {
		return Reading{}, err
	}
	batches := make(map[string]struct{})
	for record, err := range records {
		if err != nil {
			return Reading{}, err
		}
		result.RowCount += record.NumRows()
		col := record.Column(0)
		for i := 0; i < col.Len(); i++ {
			batches[col.ValueStr(i)] = struct{}{}
		}
		record.Release()
	}
	if len(batches) > 0 {
		result.BatchIDs = slices.Sorted(maps.Keys(batches))
	}
	return result, nil
}
