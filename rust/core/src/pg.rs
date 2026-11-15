pub struct Connection {
    dsn: String,
}

pub struct Relation {
    schema: String,
    table: String,
}

struct RelationStats {
    relation: Relation,
    estimated_pages: i64,
    estimated_tuples: i64,
}

pub fn new_connection(dsn: String) -> Connection {
    return Connection { dsn };
}

pub fn new_relation(schema: String, table: String) -> Relation {
    Relation { schema, table }
}

impl Relation {
    pub fn full_name(&self) -> String {
        if self.schema.is_empty() {
            return self.table.clone();
        }
        format!("{}.{}", self.schema, self.table)
    }
}
