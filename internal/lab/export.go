package lab

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

type FileDigest struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type Manifest struct {
	Table      string     `json:"table"`
	TableUUID  string     `json:"table_uuid"`
	RunID      string     `json:"run_id"`
	SnapshotID int64      `json:"snapshot_id"`
	RowCount   int64      `json:"row_count"`
	Parquet    FileDigest `json:"parquet"`
}

func ExportSnapshot(ctx context.Context, cat catalog.Catalog, ident table.Identifier, runID string, id int64, dir string) (Manifest, error) {
	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return Manifest{}, err
	}
	snapshot := tbl.Metadata().SnapshotByID(id)
	if !validRunID.MatchString(runID) || snapshot == nil || snapshot.Summary == nil ||
		snapshot.Summary.Properties[runKey] != runID {
		return Manifest{}, fmt.Errorf("snapshot %d does not belong to run %q", id, runID)
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return Manifest{}, err
	}
	schema, records, err := tbl.Scan(table.WithSnapshotID(id)).ToArrowRecords(ctx)
	if err != nil {
		return Manifest{}, err
	}
	file, err := os.CreateTemp(dir, "snapshot-*.parquet")
	if err != nil {
		return Manifest{}, err
	}
	defer os.Remove(file.Name())
	hash := sha256.New()
	writer, err := pqarrow.NewFileWriter(schema, io.MultiWriter(file, hash), nil, pqarrow.DefaultWriterProps())
	if err != nil {
		return Manifest{}, errors.Join(err, file.Close())
	}
	var rows int64
	for batch, scanErr := range records {
		if scanErr != nil {
			err = scanErr
			break
		}
		rows += batch.NumRows()
		err = writer.Write(batch)
		batch.Release()
		if err != nil {
			break
		}
	}
	if err := errors.Join(err, writer.Close(), file.Close()); err != nil {
		return Manifest{}, err
	}
	const parquetName = "snapshot.parquet"
	if err := os.Rename(file.Name(), filepath.Join(dir, parquetName)); err != nil {
		return Manifest{}, err
	}
	manifest := Manifest{
		Table: strings.Join(ident, "."), TableUUID: tbl.Metadata().TableUUID().String(),
		RunID: runID, SnapshotID: id, RowCount: rows,
		Parquet: FileDigest{Path: parquetName, SHA256: hex.EncodeToString(hash.Sum(nil))},
	}
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return Manifest{}, err
	}
	return manifest, os.WriteFile(filepath.Join(dir, "manifest.json"), append(body, '\n'), 0644)
}
