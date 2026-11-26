package snapshot

import (
	"context"
	"fmt"
	"github.com/jackc/pgx/v5"
)

// ExportSnapshot starts a repeatable read transaction and exports its snapshot.
func ExportSnapshot(ctx context.Context, conn *pgx.Conn) (pgx.Tx, string, error) {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, "", fmt.Errorf("failed to begin tx: %w", err)
	}

	var snapshotID string
	err = tx.QueryRow(ctx, "SELECT pg_export_snapshot()").Scan(&snapshotID)
	if err != nil {
		tx.Rollback(ctx)
		return nil, "", fmt.Errorf("failed to export snapshot: %w", err)
	}

	return tx, snapshotID, nil
}

// SetSnapshot starts a repeatable read transaction and sets it to the given snapshot ID.
func SetSnapshot(ctx context.Context, conn *pgx.Conn, snapshotID string) (pgx.Tx, error) {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to begin tx: %w", err)
	}

	_, err = tx.Exec(ctx, fmt.Sprintf("SET TRANSACTION SNAPSHOT '%s'", snapshotID))
	if err != nil {
		tx.Rollback(ctx)
		return nil, fmt.Errorf("failed to set snapshot: %w", err)
	}

	return tx, nil
}
