package scan

import "fmt"

type Mode string

const (
	ModePage Mode = "page"
	ModeCTID Mode = "ctid"
)

type Partition struct {
	Relation  string
	Mode      Mode
	StartPage int
	EndPage   int
	StartCTID string
	EndCTID   string
}

type Plan struct {
	Relation   string
	Partitions []Partition
}

func NewPlan(relation string, partitions []Partition) Plan {
	return Plan{Relation: relation, Partitions: partitions}
}

func BuildPagePartitions(relation string, pages int, workers int) []Partition {
	if pages <= 0 || workers <= 0 {
		return nil
	}

	chunk := pages / workers
	if pages%workers != 0 {
		chunk++
	}
	if chunk < 1 {
		chunk = 1
	}

	partitions := make([]Partition, 0, workers)
	for start := 0; start < pages; start += chunk {
		end := start + chunk
		if end > pages {
			end = pages
		}

		partitions = append(partitions, Partition{
			Relation:  relation,
			Mode:      ModePage,
			StartPage: start,
			EndPage:   end,
		})
	}

	return partitions
}

func BuildCTIDPartitions(relation string, startPage int, endPage int, workers int) []Partition {
	if workers <= 0 || endPage <= startPage {
		return nil
	}

	pageCount := endPage - startPage
	partitions := BuildPagePartitions(relation, pageCount, workers)
	for index := range partitions {
		partitions[index].Mode = ModeCTID
		partitions[index].StartCTID = fmt.Sprintf("(%d,1)", partitions[index].StartPage+startPage)
		partitions[index].EndCTID = fmt.Sprintf("(%d,1)", partitions[index].EndPage+startPage)
		partitions[index].StartPage += startPage
		partitions[index].EndPage += startPage
	}

	return partitions
}
