package main

import (
	"flag"
	"log"

	"pg-stream/internal/scan"
	"pg-stream/internal/snapshot"
)

func main() {
	relation := flag.String("relation", "public.users", "relation to plan")
	workers := flag.Int("workers", 4, "number of worker partitions")
	pages := flag.Int("pages", 1000, "estimated page count for the relation")
	snapshotID := flag.String("snapshot", "snapshot-placeholder", "exported snapshot identifier")
	startLSN := flag.String("lsn", "0/0", "snapshot start LSN")
	flag.Parse()

	if *workers < 1 {
		log.Fatal("workers must be at least 1")
	}

	state := snapshot.NewExported(*snapshotID, *startLSN)
	plan := scan.NewPlan(*relation, scan.BuildPagePartitions(*relation, *pages, *workers))

	log.Printf("coordinator ready: snapshot=%s lsn=%s relation=%s partitions=%d", state.ID, state.StartLSN, plan.Relation, len(plan.Partitions))
	for index, partition := range plan.Partitions {
		log.Printf("partition %d: mode=%s pages=%d-%d", index+1, partition.Mode, partition.StartPage, partition.EndPage)
	}
}
