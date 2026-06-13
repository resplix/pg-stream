package pg

import "fmt"

type Connection struct {
	DSN string
}

type Relation struct {
	Schema string
	Table  string
}

type RelationStats struct {
	Relation        Relation
	EstimatedPages  int64
	EstimatedTuples int64
}

func NewConnection(dsn string) Connection {
	return Connection{DSN: dsn}
}

func NewRelation(schema, table string) Relation {
	return Relation{Schema: schema, Table: table}
}

func (relation Relation) String() string {
	if relation.Schema == "" {
		return relation.Table
	}

	return fmt.Sprintf("%s.%s", relation.Schema, relation.Table)
}
