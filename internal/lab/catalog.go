package lab

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	_ "github.com/apache/iceberg-go/io/gocloud/s3"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

const warehouse = "publish-barrier"

type Config struct {
	CatalogURL      string
	ManagementURL   string
	StorageURL      string
	StorageInDocker string
	Region          string
	AccessKey       string
	SecretKey       string
}

func Defaults() Config {
	catalogURL := strings.TrimRight(env("PUBBAR_CATALOG_URL", "http://127.0.0.1:28181/catalog"), "/")
	return Config{
		CatalogURL:      catalogURL,
		ManagementURL:   env("PUBBAR_MANAGEMENT_URL", strings.TrimSuffix(catalogURL, "/catalog")+"/management/v1"),
		StorageURL:      env("PUBBAR_STORAGE_URL", "http://127.0.0.1:29000"),
		StorageInDocker: env("PUBBAR_STORAGE_INTERNAL_URL", "http://silo.localhost:29000"),
		Region:          env("PUBBAR_STORAGE_REGION", "local-01"),
		AccessKey:       env("SILO_ROOT_USER", "pubbar-silo-user"),
		SecretKey:       env("SILO_ROOT_PASSWORD", "pubbar-silo-pass"),
	}
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func (c Config) Open(ctx context.Context) (*rest.Catalog, error) {
	return rest.NewCatalog(ctx, warehouse, c.CatalogURL, rest.WithWarehouseLocation(warehouse),
		rest.WithAdditionalProps(iceberg.Properties{
			"snapshot-loading-mode":        string(rest.SnapshotModeAll),
			iceio.S3EndpointURL:            c.StorageURL,
			iceio.S3Region:                 c.Region,
			iceio.S3AccessKeyID:            c.AccessKey,
			iceio.S3SecretAccessKey:        c.SecretKey,
			iceio.S3ForceVirtualAddressing: "false",
		}))
}

func (c Config) Bootstrap(ctx context.Context) error {
	var info struct {
		Bootstrapped bool `json:"bootstrapped"`
	}
	if err := c.management(ctx, http.MethodGet, "/info", nil, &info); err != nil {
		return err
	}
	if !info.Bootstrapped {
		err := c.management(ctx, http.MethodPost, "/bootstrap", map[string]bool{"accept-terms-of-use": true}, nil)
		if err != nil {
			// A second bootstrap process may have completed the same step.
			if check := c.management(ctx, http.MethodGet, "/info", nil, &info); check != nil || !info.Bootstrapped {
				return err
			}
		}
	}

	var existing struct {
		Warehouses []struct {
			Name string `json:"name"`
		} `json:"warehouses"`
	}
	if err := c.management(ctx, http.MethodGet, "/warehouse", nil, &existing); err != nil {
		return err
	}
	for _, entry := range existing.Warehouses {
		if entry.Name == warehouse {
			return nil
		}
	}

	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(c.StorageURL),
		Credentials:  credentials.NewStaticCredentialsProvider(c.AccessKey, c.SecretKey, ""),
		Region:       c.Region,
		UsePathStyle: true,
	})
	bucket := aws.String(warehouse)
	if _, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: bucket}); err != nil {
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || (apiErr.ErrorCode() != "NotFound" && apiErr.ErrorCode() != "NoSuchBucket") {
			return fmt.Errorf("head bucket: %w", err)
		}
		if _, err = client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: bucket}); err != nil {
			if _, check := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: bucket}); check != nil {
				return fmt.Errorf("create bucket: %w", err)
			}
		}
	}

	err := c.management(ctx, http.MethodPost, "/warehouse", map[string]any{
		"warehouse-name": warehouse,
		"storage-profile": map[string]any{
			"type": "s3", "bucket": warehouse, "region": c.Region, "endpoint": c.StorageInDocker,
			"flavor": "s3-compat", "path-style-access": true, "sts-enabled": false, "remote-signing-enabled": false,
		},
		"storage-credential": map[string]string{
			"type": "s3", "credential-type": "access-key",
			"access-key-id": c.AccessKey, "secret-access-key": c.SecretKey,
		},
	}, nil)
	if err != nil {
		if check := c.management(ctx, http.MethodGet, "/warehouse", nil, &existing); check == nil {
			for _, entry := range existing.Warehouses {
				if entry.Name == warehouse {
					return nil
				}
			}
		}
		return err
	}
	return nil
}

func (c Config) management(ctx context.Context, method, path string, input, output any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.ManagementURL+path, body)
	if err != nil {
		return err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		message, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, message)
	}
	if output != nil {
		return json.NewDecoder(resp.Body).Decode(output)
	}
	return nil
}

func EnsureTable(ctx context.Context, cat catalog.Catalog, ident table.Identifier) error {
	if _, err := cat.LoadTable(ctx, ident); !errors.Is(err, catalog.ErrNoSuchTable) {
		return err
	}
	if err := cat.CreateNamespace(ctx, ident[:len(ident)-1], nil); err != nil && !errors.Is(err, catalog.ErrNamespaceAlreadyExists) {
		return err
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "order_id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "amount_cents", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 3, Name: "batch_id", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	_, err := cat.CreateTable(ctx, ident, schema)
	if errors.Is(err, catalog.ErrTableAlreadyExists) {
		return nil
	}
	return err
}
