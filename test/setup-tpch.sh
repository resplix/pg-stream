#!/bin/bash
# test/setup-tpch.sh
# Compiles TPC-H dbgen from source inside the pg-source container,
# generates data, and loads it into the source database.
set -euo pipefail

SOURCE_USER=${SOURCE_USER:-postgres}
SOURCE_PASS=${SOURCE_PASS:-test}
SOURCE_HOST=${SOURCE_HOST:-localhost}
SOURCE_PORT=${SOURCE_PORT:-5432}
SOURCE_DB=${SOURCE_DB:-dvdrental}
SCALE=${SCALE:-1}

echo "[INFO]  Setting up TPC-H (scale=$SCALE) inside pg-source container..."

# Check if TPC-H tables already exist
EXISTS=$(docker exec -e PGPASSWORD="$SOURCE_PASS" pg-source \
    psql -h localhost -p 5432 -U "$SOURCE_USER" -d "$SOURCE_DB" -tAq \
    -c "SELECT EXISTS (SELECT FROM pg_tables WHERE schemaname='public' AND tablename='lineitem');" 2>/dev/null)

if [ "$EXISTS" = "t" ]; then
    echo "[INFO]  TPC-H tables already exist, skipping."
    exit 0
fi

echo "[INFO]  Installing build tools and compiling dbgen in container..."

docker exec pg-source bash -c "
    apt-get update -qq &&
    apt-get install -y -qq git make gcc 2>/dev/null &&
    rm -rf /tmp/tpch-dbgen &&
    git clone --depth=1 https://github.com/electrum/tpch-dbgen.git /tmp/tpch-dbgen &&
    cd /tmp/tpch-dbgen &&
    make -s
" || {
    echo "[ERROR] Failed to build dbgen. Trying alternative..."
    # Fallback: use a simpler synthetic TPC-H-like schema
    docker exec pg-source bash -c "
        apt-get install -y -qq git make gcc &&
        git clone --depth=1 https://github.com/gregrahn/tpch-kit.git /tmp/tpch-kit &&
        cd /tmp/tpch-kit/dbgen && make -s
    " && docker exec pg-source bash -c "cd /tmp/tpch-kit/dbgen && ls" || true
}

echo "[INFO]  Creating TPC-H schema..."

docker exec -i -e PGPASSWORD="$SOURCE_PASS" pg-source \
    psql -h localhost -p 5432 -U "$SOURCE_USER" -d "$SOURCE_DB" <<'SQL'
DROP TABLE IF EXISTS lineitem CASCADE;
DROP TABLE IF EXISTS orders CASCADE;
DROP TABLE IF EXISTS partsupp CASCADE;
DROP TABLE IF EXISTS part CASCADE;
DROP TABLE IF EXISTS supplier CASCADE;
DROP TABLE IF EXISTS customer CASCADE;
DROP TABLE IF EXISTS nation CASCADE;
DROP TABLE IF EXISTS region CASCADE;

CREATE TABLE region (
    r_regionkey  INTEGER PRIMARY KEY,
    r_name       CHAR(25) NOT NULL,
    r_comment    VARCHAR(152)
);

CREATE TABLE nation (
    n_nationkey  INTEGER PRIMARY KEY,
    n_name       CHAR(25) NOT NULL,
    n_regionkey  INTEGER NOT NULL REFERENCES region(r_regionkey),
    n_comment    VARCHAR(152)
);

CREATE TABLE supplier (
    s_suppkey    INTEGER PRIMARY KEY,
    s_name       CHAR(25) NOT NULL,
    s_address    VARCHAR(40) NOT NULL,
    s_nationkey  INTEGER NOT NULL REFERENCES nation(n_nationkey),
    s_phone      CHAR(15) NOT NULL,
    s_acctbal    DECIMAL(15,2) NOT NULL,
    s_comment    VARCHAR(101) NOT NULL
);

CREATE TABLE part (
    p_partkey    INTEGER PRIMARY KEY,
    p_name       VARCHAR(55) NOT NULL,
    p_mfgr       CHAR(25) NOT NULL,
    p_brand      CHAR(10) NOT NULL,
    p_type       VARCHAR(25) NOT NULL,
    p_size       INTEGER NOT NULL,
    p_container  CHAR(10) NOT NULL,
    p_retailprice DECIMAL(15,2) NOT NULL,
    p_comment    VARCHAR(23) NOT NULL
);

CREATE TABLE partsupp (
    ps_partkey   INTEGER NOT NULL REFERENCES part(p_partkey),
    ps_suppkey   INTEGER NOT NULL REFERENCES supplier(s_suppkey),
    ps_availqty  INTEGER NOT NULL,
    ps_supplycost DECIMAL(15,2) NOT NULL,
    ps_comment   VARCHAR(199) NOT NULL,
    PRIMARY KEY (ps_partkey, ps_suppkey)
);

CREATE TABLE customer (
    c_custkey    INTEGER PRIMARY KEY,
    c_name       VARCHAR(25) NOT NULL,
    c_address    VARCHAR(40) NOT NULL,
    c_nationkey  INTEGER NOT NULL REFERENCES nation(n_nationkey),
    c_phone      CHAR(15) NOT NULL,
    c_acctbal    DECIMAL(15,2) NOT NULL,
    c_mktsegment CHAR(10) NOT NULL,
    c_comment    VARCHAR(117) NOT NULL
);

CREATE TABLE orders (
    o_orderkey   INTEGER PRIMARY KEY,
    o_custkey    INTEGER NOT NULL REFERENCES customer(c_custkey),
    o_orderstatus CHAR(1) NOT NULL,
    o_totalprice DECIMAL(15,2) NOT NULL,
    o_orderdate  DATE NOT NULL,
    o_orderpriority CHAR(15) NOT NULL,
    o_clerk      CHAR(15) NOT NULL,
    o_shippriority INTEGER NOT NULL,
    o_comment    VARCHAR(79) NOT NULL
);

CREATE TABLE lineitem (
    l_orderkey   INTEGER NOT NULL REFERENCES orders(o_orderkey),
    l_partkey    INTEGER NOT NULL,
    l_suppkey    INTEGER NOT NULL,
    l_linenumber INTEGER NOT NULL,
    l_quantity   DECIMAL(15,2) NOT NULL,
    l_extendedprice DECIMAL(15,2) NOT NULL,
    l_discount   DECIMAL(15,2) NOT NULL,
    l_tax        DECIMAL(15,2) NOT NULL,
    l_returnflag CHAR(1) NOT NULL,
    l_linestatus CHAR(1) NOT NULL,
    l_shipdate   DATE NOT NULL,
    l_commitdate DATE NOT NULL,
    l_receiptdate DATE NOT NULL,
    l_shipinstruct CHAR(25) NOT NULL,
    l_shipmode   CHAR(10) NOT NULL,
    l_comment    VARCHAR(44) NOT NULL,
    PRIMARY KEY (l_orderkey, l_linenumber)
);
SQL

echo "[INFO]  Generating and loading TPC-H data (scale=$SCALE)..."

# Use dbgen inside the container to generate data and pipe directly into psql
DBGEN_PATH=""
if docker exec pg-source test -f /tmp/tpch-dbgen/dbgen 2>/dev/null; then
    DBGEN_PATH="/tmp/tpch-dbgen"
elif docker exec pg-source test -f /tmp/tpch-kit/dbgen/dbgen 2>/dev/null; then
    DBGEN_PATH="/tmp/tpch-kit/dbgen"
fi

if [ -z "$DBGEN_PATH" ]; then
    echo "[ERROR] dbgen binary not found. Falling back to synthetic data generation."
    # Fallback: generate a small synthetic TPC-H dataset using SQL
    docker exec -i -e PGPASSWORD="$SOURCE_PASS" pg-source \
        psql -h localhost -p 5432 -U "$SOURCE_USER" -d "$SOURCE_DB" <<'SQL'
-- Synthetic TPC-H data (scale 0.001 - for schema testing)
INSERT INTO region VALUES (0,'AFRICA','lar deposits. blithely final packages cajole. regular waters are final requests. regular accounts are according to ');
INSERT INTO region VALUES (1,'AMERICA','hs use ironic, even requests. s');
INSERT INTO region VALUES (2,'ASIA','ges. thinly even pinto beans ca');
INSERT INTO region VALUES (3,'EUROPE','ly final courts cajole furiously final excuse');
INSERT INTO region VALUES (4,'MIDDLE EAST','uickly special accounts cajole carefully blithely close requests. carefully final asymptotes haggle furiousl');

INSERT INTO nation VALUES (0,'ALGERIA',0,' haggle. carefully final deposits detect slyly agai');
INSERT INTO nation VALUES (1,'ARGENTINA',1,'al foxes promise slyly according to the regular accounts. bold requests alon');
INSERT INTO nation VALUES (2,'BRAZIL',1,'y alongside of the pending deposits. carefully special packages are about the ironic forges. slyly special ');
INSERT INTO nation VALUES (3,'CANADA',1,'eas hang ironic, silent packages. slyly regular packages are furiously over the tithes. fluffily bold');
INSERT INTO nation VALUES (4,'EGYPT',4,'y above the carefully unusual theodolites. final dugouts are quickly across the furiously regular d');
INSERT INTO nation VALUES (5,'ETHIOPIA',0,'ven packages wake quickly. regu');
INSERT INTO nation VALUES (6,'FRANCE',3,'refully final requests. regular, ironi');
INSERT INTO nation VALUES (7,'GERMANY',3,'l platelets. regular accounts x-ray: unusual, regular acco');
INSERT INTO nation VALUES (8,'INDIA',2,'ss excuses cajole slyly across the packages. deposits print aroun');
INSERT INTO nation VALUES (9,'INDONESIA',2,' slyly express asymptotes. regular deposits haggle slyly. carefully ironic hockey players sleep blithely. carefull');
INSERT INTO nation VALUES (10,'IRAN',4,'efully alongside of the slyly final dependencies. ');
INSERT INTO nation VALUES (11,'IRAQ',4,'nic deposits boost atop the quickly final requests? quickly regula');
INSERT INTO nation VALUES (12,'JAPAN',2,'ously. final, express gifts cajole a');
INSERT INTO nation VALUES (13,'JORDAN',4,'ic deposits are blithely about the carefully regular pa');
INSERT INTO nation VALUES (14,'KENYA',0,' pending excuses haggle furiously deposits. pending, express pinto beans wake fluffily past t');
INSERT INTO nation VALUES (15,'MOROCCO',0,'rns. blithely bold courts among the closely regular packages use furiously bold platelets?');
INSERT INTO nation VALUES (16,'MOZAMBIQUE',0,'s. ironic, unusual asymptotes wake blithely r');
INSERT INTO nation VALUES (17,'PERU',1,'platelets. blithely pending dependencies use fluffily across the even pinto beans. carefully silent accoun');
INSERT INTO nation VALUES (18,'CHINA',2,'c economies. quickly blithely superior fluffily');
INSERT INTO nation VALUES (19,'ROMANIA',3,'ular asymptotes are about the furious multipliers. express dependencies nag above the ironically ironic account');
INSERT INTO nation VALUES (20,'SAUDI ARABIA',4,'ts. silent requests haggle. closely express packages sleep across the blithely');
INSERT INTO nation VALUES (21,'VIETNAM',2,'hely enticingly express accounts. even, final ');
INSERT INTO nation VALUES (22,'RUSSIA',3,' requests against the platelets use never according to the quickly regular pint');
INSERT INTO nation VALUES (23,'UNITED KINGDOM',3,'eans boost carefully special requests. accounts are. carefull');
INSERT INTO nation VALUES (24,'UNITED STATES',1,'y final packages. slow foxes cajole quickly. quickly silent platelets breach ironic accounts. unusual pinto be');

INSERT INTO supplier SELECT
    s, 'Supplier#'||lpad(s::text,9,'0'), repeat('x', 25), (s % 25), '10-'||(100+s%900)||'-'||(100+s%900)||'-1234',
    round((s*1.5)::numeric, 2), 'comment'
FROM generate_series(1, 100) s;

INSERT INTO part SELECT
    p, 'Part '||p, 'Manufacturer#'||(1+p%5), 'Brand#'||(10*(1+p%5)+(1+p%5)),
    'STANDARD ANODIZED TIN', (1+p%50), 'SM BOX', round((p*0.9)::numeric,2), 'comment'
FROM generate_series(1, 200) p;

INSERT INTO partsupp SELECT
    p, s, (p*10), round((p*0.01)::numeric,2), 'comment'
FROM generate_series(1,200) p, generate_series(1,4) s
ON CONFLICT DO NOTHING;

INSERT INTO customer SELECT
    c, 'Customer#'||lpad(c::text,9,'0'), repeat('x',30), (c%25), '00-000-000-0000',
    round((c*1.2)::numeric,2), 'BUILDING', 'comment'
FROM generate_series(1, 150) c;

INSERT INTO orders SELECT
    o, (1+o%150), 'O', round((o*100.5)::numeric,2), date '1995-01-01' + (o%1000),
    '1-URGENT', 'Clerk#000000001', 0, 'comment'
FROM generate_series(1, 1500) o;

INSERT INTO lineitem SELECT
    o, (1+o%200), (1+o%100), l,
    round((l*10.0)::numeric,2), round((l*100.5)::numeric,2),
    round((l*0.05)::numeric,2), round((l*0.02)::numeric,2),
    'A', 'F', date '1995-01-01' + (o%1000), date '1995-06-01' + (o%1000), date '1995-08-01' + (o%1000),
    'DELIVER IN PERSON', 'SHIP', 'comment'
FROM generate_series(1,1500) o, generate_series(1,4) l;
SQL
    echo "[INFO]  Synthetic TPC-H data loaded (schema validation mode)."
else
    # Run dbgen and pipe data directly
    for tbl in region nation supplier part partsupp customer orders lineitem; do
        echo "[INFO]  Generating $tbl..."
        docker exec pg-source bash -c "
            cd $DBGEN_PATH && ./dbgen -f -s $SCALE -T ${tbl:0:1} -q 2>/dev/null
            cat ${tbl}.tbl 2>/dev/null || true" | \
        docker exec -i -e PGPASSWORD="$SOURCE_PASS" pg-source \
            psql -h localhost -p 5432 -U "$SOURCE_USER" -d "$SOURCE_DB" \
            -c "\\copy $tbl FROM STDIN WITH (FORMAT csv, DELIMITER '|')" 2>/dev/null || true
    done
fi

echo "[INFO]  TPC-H setup complete."

# Print row counts
docker exec -e PGPASSWORD="$SOURCE_PASS" pg-source \
    psql -h localhost -p 5432 -U "$SOURCE_USER" -d "$SOURCE_DB" -c "
SELECT 'region'    AS tbl, COUNT(*) FROM region    UNION ALL
SELECT 'nation',          COUNT(*) FROM nation     UNION ALL
SELECT 'supplier',        COUNT(*) FROM supplier   UNION ALL
SELECT 'part',            COUNT(*) FROM part       UNION ALL
SELECT 'partsupp',        COUNT(*) FROM partsupp   UNION ALL
SELECT 'customer',        COUNT(*) FROM customer   UNION ALL
SELECT 'orders',          COUNT(*) FROM orders     UNION ALL
SELECT 'lineitem',        COUNT(*) FROM lineitem;
"
