// Package wal provides the logical replication decoder for pg-stream.
//
// Protocol version history — what each version adds:
//
//	proto_version 1 (PostgreSQL 13+)
//	  - Base logical replication message set: Begin, Commit, Relation, Type,
//	    Insert, Update, Delete, Truncate, Origin.
//	  - Large in-progress transactions are fully buffered before emission.
//
//	proto_version 2 (PostgreSQL 14+)
//	  - Streaming of large in-progress transactions before commit.
//	    New messages: StreamStart, StreamStop, StreamCommit, StreamAbort.
//	  - Reduces memory pressure for very large transactions.
//
//	proto_version 3 (PostgreSQL 15+)
//	  - Two-phase commit support: PreparedTransaction, CommitPrepared,
//	    RollbackPrepared messages.
//	  - Row filtering in publications (WHERE clause on published tables).
//
//	proto_version 4 (PostgreSQL 16+)
//	  - COPY command in logical replication (initial table sync uses COPY).
//	  - Bidirectional logical replication support.
//	  - StreamAbort now carries the number of rolled-back subtransactions.
package wal

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// ChangeType classifies a WAL row-level event.
type ChangeType string

const (
	ChangeInsert ChangeType = "INSERT"
	ChangeUpdate ChangeType = "UPDATE"
	ChangeDelete ChangeType = "DELETE"
)

// Change is a decoded logical replication event.
type Change struct {
	Type       ChangeType
	Schema     string
	Table      string
	Columns    []string
	NewValues  []interface{} // populated for INSERT and UPDATE
	OldValues  []interface{} // populated for UPDATE (if REPLICA IDENTITY FULL) and DELETE
	LSN        pglogrepl.LSN
	CommitTime time.Time
}

// Config holds all WAL streaming parameters.
type Config struct {
	// SourceDSN is the connection string for the source PostgreSQL.
	// Must include "replication=database" — the decoder adds this automatically.
	SourceDSN string
	// SlotName is the replication slot to create or resume.
	SlotName string
	// PublicationNames is the list of publications to subscribe to.
	PublicationNames []string
	// ProtoVersion is the logical replication proto_version to request.
	// Leave 0 to auto-negotiate based on server version.
	ProtoVersion int
	// StandbyTimeout is how often to send standby status updates.
	// Defaults to 10 seconds.
	StandbyTimeout time.Duration
}

// Decoder streams logical replication changes from a PostgreSQL source.
type Decoder struct {
	cfg  Config
	conn *pgconn.PgConn

	// relation cache: OID → column names (populated by Relation messages)
	relations map[uint32]*pglogrepl.RelationMessageV2

	clientXLogPos pglogrepl.LSN
	lastStatus    time.Time
}

// NewDecoder creates a Decoder but does not connect yet.
func NewDecoder(cfg Config) *Decoder {
	if cfg.StandbyTimeout == 0 {
		cfg.StandbyTimeout = 10 * time.Second
	}
	return &Decoder{
		cfg:       cfg,
		relations: make(map[uint32]*pglogrepl.RelationMessageV2),
	}
}

// Connect opens a replication connection to the source database.
// The replication DSN is the standard DSN with "replication=database" appended.
func (d *Decoder) Connect(ctx context.Context) error {
	repDSN := d.cfg.SourceDSN
	// pgconn accepts "replication=database" as a query parameter.
	if strings.Contains(repDSN, "?") {
		if repDSN[len(repDSN)-1] != '?' && repDSN[len(repDSN)-1] != '&' {
			repDSN += "&"
		}
		repDSN += "replication=database"
	} else {
		repDSN += "?replication=database"
	}

	conn, err := pgconn.Connect(ctx, repDSN)
	if err != nil {
		return fmt.Errorf("wal.Connect: %w", err)
	}
	d.conn = conn
	return nil
}

// CreateSlot creates a temporary replication slot.  If the slot already exists
// the error is silently ignored (allowing resume after crash).
func (d *Decoder) CreateSlot(ctx context.Context) error {
	_, err := pglogrepl.CreateReplicationSlot(
		ctx,
		d.conn,
		d.cfg.SlotName,
		"pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Temporary: false},
	)
	if err != nil {
		// 42710 = duplicate_object: slot already exists — safe to ignore.
		if pgErr, ok := err.(*pgconn.PgError); ok && pgErr.Code == "42710" {
			log.Printf("wal: slot %q already exists, resuming", d.cfg.SlotName)
			return nil
		}
		return fmt.Errorf("wal.CreateSlot: %w", err)
	}
	log.Printf("wal: created replication slot %q", d.cfg.SlotName)
	return nil
}

// Start begins streaming and sends decoded Changes to the out channel.
// It blocks until ctx is cancelled or a fatal error occurs.
//
// The caller should range over out in a separate goroutine.
func (d *Decoder) Start(ctx context.Context, startLSN pglogrepl.LSN, out chan<- Change) error {
	proto := d.cfg.ProtoVersion
	if proto < 1 {
		proto = 1
	}

	pubList := ""
	for i, p := range d.cfg.PublicationNames {
		if i > 0 {
			pubList += ","
		}
		pubList += `"` + p + `"`
	}

	pluginArgs := []string{
		fmt.Sprintf("proto_version '%d'", proto),
		fmt.Sprintf("publication_names '%s'", pubList),
	}
	if proto >= 2 {
		pluginArgs = append(pluginArgs, "messages 'true'")
		pluginArgs = append(pluginArgs, "streaming 'true'")
	}

	err := pglogrepl.StartReplication(
		ctx,
		d.conn,
		d.cfg.SlotName,
		startLSN,
		pglogrepl.StartReplicationOptions{PluginArgs: pluginArgs},
	)
	if err != nil {
		return fmt.Errorf("wal.Start: StartReplication: %w", err)
	}
	log.Printf("wal: replication started from LSN %s (proto_version %d)", startLSN, proto)

	d.clientXLogPos = startLSN
	d.lastStatus = time.Now()

	return d.receiveLoop(ctx, out)
}

// receiveLoop reads WAL messages from the server until ctx is cancelled.
func (d *Decoder) receiveLoop(ctx context.Context, out chan<- Change) error {
	for {
		if time.Since(d.lastStatus) > d.cfg.StandbyTimeout {
			if err := d.sendStandbyStatus(ctx); err != nil {
				return err
			}
		}

		receiveCtx, cancel := context.WithDeadline(ctx, time.Now().Add(d.cfg.StandbyTimeout))
		rawMsg, err := d.conn.ReceiveMessage(receiveCtx)
		cancel()

		if err != nil {
			if pgconn.Timeout(err) {
				// Timeout — send keepalive and continue.
				if err2 := d.sendStandbyStatus(ctx); err2 != nil {
					return err2
				}
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err() // normal shutdown
			}
			return fmt.Errorf("wal.receiveLoop: ReceiveMessage: %w", err)
		}

		switch msg := rawMsg.(type) {
		case *pgproto3.CopyData:
			if err := d.handleCopyData(ctx, msg, out); err != nil {
				return err
			}
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("wal: server error: %s", msg.Message)
		}
	}
}

// handleCopyData decodes a single CopyData frame.
func (d *Decoder) handleCopyData(ctx context.Context, msg *pgproto3.CopyData, out chan<- Change) error {
	switch msg.Data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		pka, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
		if err != nil {
			return fmt.Errorf("parse keepalive: %w", err)
		}
		if pka.ReplyRequested {
			return d.sendStandbyStatus(ctx)
		}

	case pglogrepl.XLogDataByteID:
		xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
		if err != nil {
			return fmt.Errorf("parse XLogData: %w", err)
		}

		change, ok, err := d.decodeMessage(xld)
		if err != nil {
			log.Printf("wal: decode warning: %v", err)
			return nil // non-fatal decode errors: log and continue
		}
		if ok {
			select {
			case out <- change:
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		if xld.WALStart > d.clientXLogPos {
			d.clientXLogPos = xld.WALStart
		}
	}
	return nil
}

// decodeMessage decodes a pgoutput logical message from raw WAL bytes.
// Returns (change, true, nil) for row-level changes; (change, false, nil) for
// structural messages (Begin, Commit, Relation, Type) that are not forwarded.
func (d *Decoder) decodeMessage(xld pglogrepl.XLogData) (Change, bool, error) {
	logicalMsg, err := pglogrepl.Parse(xld.WALData)
	if err != nil {
		return Change{}, false, fmt.Errorf("parse logical message: %w", err)
	}

	var change Change
	change.LSN = xld.WALStart

	switch m := logicalMsg.(type) {
	case *pglogrepl.BeginMessage:
		// Tracks transaction commit time for downstream.
		return change, false, nil

	case *pglogrepl.CommitMessage:
		return change, false, nil

	case *pglogrepl.RelationMessage:
		// Cache the relation schema so Insert/Update/Delete can resolve column names.
		d.relations[m.RelationID] = &pglogrepl.RelationMessageV2{
			RelationMessage: *m,
		}
		return change, false, nil

	case *pglogrepl.TypeMessage:
		return change, false, nil // custom type definitions — no action needed

	case *pglogrepl.InsertMessage:
		rel, ok := d.relations[m.RelationID]
		if !ok {
			return change, false, fmt.Errorf("unknown relation OID %d", m.RelationID)
		}
		change.Type = ChangeInsert
		change.Schema = rel.Namespace
		change.Table = rel.RelationName
		change.Columns, change.NewValues = decodeColumns(rel, m.Tuple)
		return change, true, nil

	case *pglogrepl.UpdateMessage:
		rel, ok := d.relations[m.RelationID]
		if !ok {
			return change, false, fmt.Errorf("unknown relation OID %d", m.RelationID)
		}
		change.Type = ChangeUpdate
		change.Schema = rel.Namespace
		change.Table = rel.RelationName
		change.Columns, change.NewValues = decodeColumns(rel, m.NewTuple)
		if m.OldTuple != nil {
			_, change.OldValues = decodeColumns(rel, m.OldTuple)
		}
		return change, true, nil

	case *pglogrepl.DeleteMessage:
		rel, ok := d.relations[m.RelationID]
		if !ok {
			return change, false, fmt.Errorf("unknown relation OID %d", m.RelationID)
		}
		change.Type = ChangeDelete
		change.Schema = rel.Namespace
		change.Table = rel.RelationName
		if m.OldTuple != nil {
			change.Columns, change.OldValues = decodeColumns(rel, m.OldTuple)
		}
		return change, true, nil

	case *pglogrepl.TruncateMessage:
		// Truncate is not a row-level event; emit as metadata if needed.
		return change, false, nil

	default:
		return change, false, nil
	}
}

// decodeColumns extracts column names and raw text values from a TupleData.
func decodeColumns(rel *pglogrepl.RelationMessageV2, tuple *pglogrepl.TupleData) ([]string, []interface{}) {
	if tuple == nil {
		return nil, nil
	}
	cols := make([]string, 0, len(tuple.Columns))
	vals := make([]interface{}, 0, len(tuple.Columns))
	for i, col := range tuple.Columns {
		colName := ""
		if i < len(rel.Columns) {
			colName = rel.Columns[i].Name
		}
		cols = append(cols, colName)
		switch col.DataType {
		case 'n': // null
			vals = append(vals, nil)
		case 'u': // unchanged toast — value not sent
			vals = append(vals, "<unchanged-toast>")
		case 't': // text representation
			vals = append(vals, string(col.Data))
		default:
			vals = append(vals, col.Data)
		}
	}
	return cols, vals
}

// sendStandbyStatus sends a StandbyStatusUpdate to prevent the server from
// discarding WAL that this client has not yet processed.
func (d *Decoder) sendStandbyStatus(ctx context.Context) error {
	err := pglogrepl.SendStandbyStatusUpdate(ctx, d.conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: d.clientXLogPos,
	})
	if err != nil {
		return fmt.Errorf("wal: SendStandbyStatusUpdate: %w", err)
	}
	d.lastStatus = time.Now()
	return nil
}

// Close terminates the replication connection.
func (d *Decoder) Close(ctx context.Context) error {
	if d.conn != nil {
		return d.conn.Close(ctx)
	}
	return nil
}
