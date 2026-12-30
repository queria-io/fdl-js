#!/usr/bin/env bash
# Builds test/fixture/rest-repo with the fdl v2 command (https://github.com/queria-io/fdl).
# Usage: FDL=fdl PYTHON=python test/make-fixture.sh
# PYTHON has duckdb 2 or later with the ducklake extension installed.
# Keep the older repo/ as a preview-format fixture.
set -euo pipefail
cd "$(dirname "$0")/fixture"
FDL=$(command -v "${FDL:-fdl}")
PYTHON=${PYTHON:-python}
export FDL_AUTHOR_NAME=test
rm -rf rest-repo work && mkdir work
sql() {
  "$PYTHON" - "$1" <<'PY'
import sys, duckdb
con = duckdb.connect()
con.execute("INSTALL ducklake; LOAD ducklake")
con.execute("ATTACH 'ducklake:work/lake.duckdb' AS lake (DATA_PATH 'work/tables/', DATA_INLINING_ROW_LIMIT 0)")
con.execute(sys.argv[1])
PY
}
release() {
  "$FDL" -C work commit -m "$1"
  "$FDL" -C work push
  "$FDL" -C work publish
}
$FDL -C work init
"$PYTHON" - <<'PY'
import json
path = "work/datapackage.json"
package = json.load(open(path))
package["name"] = "lake"
package["fdl:ducklake"] = {"catalog": "lake.duckdb", "path": "tables/"}
package["fdl:publish"] = {"local": {"url": "https://example.org/lake/", "store": "../rest-repo"}}
json.dump(package, open(path, "w"))
PY
sql "
CALL lake.set_option('parquet_row_group_size', 2048);
CALL lake.set_option('parquet_compression', 'zstd');
CREATE SCHEMA lake.geo;
CREATE TABLE lake.geo.town AS
  SELECT printf('%06d', i // 1000) AS local_government_code, i AS n, 'town ' || i AS name
  FROM range(10000) t(i) ORDER BY local_government_code;
CREATE TABLE lake.main.gone AS SELECT i FROM range(10) t(i);
CREATE TABLE lake.main.renamed AS SELECT i AS a FROM range(10) t(i);
CREATE TABLE lake.main.widened AS SELECT 1::INTEGER AS a, 4294967295::UINTEGER AS u;
CREATE TABLE lake.main.empty (x INTEGER);
CREATE TABLE lake.main.nested AS
  SELECT 1 AS id, {'a': 1, 'b': 'x'} AS s, [{'p': 1}] AS l, MAP {'k': {'q': 2}} AS m;
"
release First
sql "
DELETE FROM lake.main.gone WHERE i < 3;
ALTER TABLE lake.main.renamed RENAME COLUMN a TO b;
INSERT INTO lake.main.renamed SELECT i AS b FROM range(10, 13) t(i);
ALTER TABLE lake.main.renamed ADD COLUMN c VARCHAR;
UPDATE lake.main.renamed SET c = 'x' WHERE b = 12;
ALTER TABLE lake.main.widened ALTER a TYPE BIGINT;
INSERT INTO lake.main.widened VALUES (2, 3);
ALTER TABLE lake.main.nested RENAME COLUMN s.a TO a2;
ALTER TABLE lake.main.nested ADD COLUMN s.c INTEGER;
ALTER TABLE lake.main.nested RENAME COLUMN l.element.p TO p2;
ALTER TABLE lake.main.nested RENAME COLUMN m.value.q TO q2;
INSERT INTO lake.main.nested (id, s, l, m) VALUES (2, {'a2': 3, 'b': 'y', 'c': 4}, [{'p2': 5}], MAP {'j': {'q2': 6}});
"
release Second
# Only the data changes
sql "DELETE FROM lake.main.gone WHERE i < 5"
release Third
rm -rf work
# Retain the static REST endpoints, their Iceberg metadata and all data files.
rm -rf rest-repo/profiles rest-repo/history rest-repo/releases rest-repo/commits
# The reader needs only pinned REST responses and the Avro and Puffin objects.
rm -rf rest-repo/rest/v1 rest-repo/assets
find rest-repo/catalog -name "*.metadata.json" -delete
# A plain Parquet file for the row group filters: kind is not sorted, so only its bloom filter
# tells the groups apart; addr is sorted, in code point order
"$PYTHON" - <<'PY'
import duckdb
duckdb.connect().execute("""
COPY (
  SELECT i AS n,
    CASE WHEN i % 2 = 0 THEN 'a' WHEN i % 3 = 0 THEN 'z' ELSE chr((98 + i // 2048)::INTEGER) END AS kind,
    CASE WHEN i < 4096 THEN '大阪府' WHEN i < 8192 THEN '東京都' ELSE '神奈川県' END || printf('%05d', i) AS addr
  FROM range(10240) t(i) ORDER BY i
) TO 'kinds.parquet' (ROW_GROUP_SIZE 2048, COMPRESSION zstd)
""")
PY
