package main

import (
	"context"
	"fmt"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
)

func main() {
	conn, err := pgconn.Connect(context.Background(), "postgres://postgres:test@localhost:5432/dvdrental?replication=database")
	if err != nil { panic(err) }
	
	err = pglogrepl.StartReplication(
		context.Background(),
		conn,
		"pg_stream_slot",
		0,
		pglogrepl.StartReplicationOptions{PluginArgs: []string{
			"proto_version '1'",
			"publication_names '\"dvdrental_pub\"'",
		}},
	)
	fmt.Printf("Error 1: %v\n", err)
	conn.Close(context.Background())
}
