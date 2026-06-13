package main

import (
	"flag"
	"log"

	"pg-stream/internal/pg"
	"pg-stream/internal/scan"
	"pg-stream/internal/snapshot"
)

func main() {
	relation := flag.String("relation", "public.users", "relation to scan")
	mode := flag.String("mode", string(scan.ModePage), "partition mode")
	startPage := flag.Int("start-page", 0, "start page, inclusive")
	endPage := flag.Int("end-page", 0, "end page, exclusive")
	snapshotID := flag.String("snapshot", "snapshot-placeholder", "exported snapshot identifier")
	dsn := flag.String("dsn", "", "PostgreSQL connection string")
	flag.Parse()

	target := pg.NewConnection(*dsn)
	state := snapshot.NewExported(*snapshotID, "0/0")
	partition := scan.Partition{
		Relation:  *relation,
		Mode:      scan.Mode(*mode),
		StartPage: *startPage,
		EndPage:   *endPage,
	}

	log.Printf("worker ready: dsn=%s snapshot=%s relation=%s mode=%s range=%d-%d", target.DSN, state.ID, partition.Relation, partition.Mode, partition.StartPage, partition.EndPage)
}
