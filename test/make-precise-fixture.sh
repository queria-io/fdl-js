#!/usr/bin/env bash
# Builds test/fixture/precise with the fdl command (2.0 or later): decimals with many digits and
# timestamps one microsecond apart, and the rows DuckDB answers for each condition (reference.json).
# Usage: FDL=fdl PYTHON=python test/make-precise-fixture.sh
# PYTHON has duckdb 1.4 or later
set -euo pipefail
cd "$(dirname "$0")/fixture"
FDL=$(command -v "${FDL:-fdl}")
PYTHON=${PYTHON:-python}
export FDL_AUTHOR_NAME=test
rm -rf precise work && mkdir work
"$FDL" -C work init
"$PYTHON" - <<'PY'
import json
import duckdb

path = "work/datapackage.json"
package = json.load(open(path))
package["name"] = "lake"
package["fdl:ducklake"] = {"catalog": "lake.duckdb", "path": "tables/"}
package["fdl:publish"] = {"local": {"url": "https://example.org/lake/", "store": "../precise"}}
json.dump(package, open(path, "w"))

con = duckdb.connect()
q = con.execute
q("SET timezone = 'UTC'; LOAD ducklake")
q("ATTACH 'ducklake:work/lake.duckdb' AS lake (DATA_PATH 'work/tables/', DATA_INLINING_ROW_LIMIT 0)")
q("""
CREATE TEMP TABLE truth AS SELECT id::BIGINT AS id,
  CASE WHEN id % 19 = 0 THEN NULL ELSE ((CASE WHEN id % 2 = 0 THEN '-' ELSE '' END) || '1234567890123456.' || lpad((id % 100)::VARCHAR, 2, '0'))::DECIMAL(18,2) END AS amount,
  CASE WHEN id % 23 = 0 THEN NULL ELSE ((CASE WHEN id % 2 = 0 THEN '-' ELSE '' END) || '1234567890123456789012345678.' || lpad((id % 1000)::VARCHAR, 10, '0'))::DECIMAL(38,10) END AS wide,
  CASE WHEN id % 29 = 0 THEN NULL ELSE make_timestamp((id - 1501)::BIGINT) END AS stamp,
  CASE WHEN id % 31 = 0 THEN NULL ELSE make_timestamptz(1709200862123456 + id::BIGINT) END AS instant
FROM range(3001) t(id)
""")
q("CREATE TABLE lake.main.precise AS FROM truth WHERE id < 1500")
q("INSERT INTO lake.main.precise FROM truth WHERE id >= 1500")
q("DELETE FROM lake.main.precise WHERE id IN (2, 1501, 2999)")
q("CREATE TEMP TABLE t AS FROM truth WHERE id NOT IN (2, 1501, 2999)")

conditions = []
for column, value in [
    ("id", "1500"),
    ("amount", "1234567890123456.01"),
    ("wide", "-1234567890123456789012345678.0000000500"),
    ("stamp", "timestamp '1969-12-31 23:59:59.999999'"),
    ("instant", "timestamptz '2024-02-29 10:01:02.123457+00'"),
]:
    conditions += [f"{column} {op} {value}" for op in ["=", "<>", "<", "<=", ">", ">="]]
    conditions += [f"{column} is null", f"{column} is not null"]
conditions += [
    "amount > 1234567890123456.50",
    "amount between 1234567890123456.01 and 1234567890123456.03",
    "amount = -1234567890123456.02 or amount is null",
    "stamp >= timestamp '1970-01-01 00:00:00' and amount > 0",
    "instant > timestamp '2024-02-29 10:01:02.123457'",
    "instant = timestamptz '2024-02-29 19:01:02.123457+09'",
    "id in (2,1501,2999)",
    # Conditions on ranges of sorted values
    "id >= 1000 and id < 1100",
    "amount in (1234567890123456.07, -1234567890123456.08)",
    "amount >= -1234567890123456.05 and amount <= 1234567890123456.05",
    "stamp = timestamp '1970-01-01 00:00:00.000100'",
    "id > 2900 and amount < 0",
    "wide > 1234567890123456789012345678.0000000998",
]
# The rows of each answer as a bit per id, in hexadecimal: bit 0 is id 0
reference = [
    {"where": c, "ids": format(sum(1 << i for (i,) in q(f"SELECT id FROM t WHERE {c}").fetchall()), "x")}
    for c in conditions
]
with open("work/reference.json", "w") as output:
    json.dump(reference, output, indent=2)
    output.write("\n")
PY
"$FDL" -C work commit -m first
"$FDL" -C work push
"$FDL" -C work publish
mv work/reference.json precise/reference.json
# Only what the tests read
rm -rf work precise/assets precise/profiles precise/commits precise/rest/v1 precise/history precise/releases
find precise/catalog -name "*.metadata.json" -delete
