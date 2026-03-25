package consumer

import (
	"context"
	_ "embed"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

//go:embed sql/001_init.sql
var migrationSQL string

// ApplyMigrations executes the ClickHouse DDL migrations.
func ApplyMigrations(ctx context.Context, conn driver.Conn) error {
	for _, stmt := range strings.Split(migrationSQL, ";") {
		if stmt = strings.TrimSpace(stmt); stmt == "" {
			continue
		}
		if err := conn.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}
