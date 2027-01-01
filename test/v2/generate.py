"""Run with uv run --no-project --with duckdb==2.0.1 python test/v2/generate.py /path/to/fdl /fresh/output.
Install DuckDB's ducklake and iceberg extensions first. Each run creates new commit IDs.
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import duckdb

QUERIES = [
    'SELECT id, region FROM "main.shops" ORDER BY id',
    'SELECT id, shop_id, amount FROM "main.sales" ORDER BY id',
    'SELECT n FROM "main.blank"',
    'SELECT s.region, SUM(t.amount) AS total, COUNT(*) AS orders '
    'FROM "main.sales" t JOIN "main.shops" s ON t.shop_id = s.id '
    'WHERE t.amount >= 10 GROUP BY s.region ORDER BY total DESC LIMIT 2',
]


def generate(root, binary, output):
    work, site = root / "project", root / "site"
    work.mkdir()
    site.mkdir()

    def cli(*args):
        return subprocess.check_output(
            [binary, *args], cwd=work, env=dict(os.environ, FDL_AUTHOR_NAME="Test"),
            text=True, timeout=90,
        ).strip()

    print(cli("--version"), "DuckDB", duckdb.__version__)
    cli("init", "--name", "sample")
    cli("host", "add", site, "--url", "https://example.org/lake/")
    source = work / "datapackage.json"
    doc = json.loads(source.read_text())
    cli("config", "ducklake", "metadata.db", "--path", "tables/")
    doc["licenses"] = ["CC0-1.0"]
    source.write_text(json.dumps(doc))
    queries = [{"sql": sql} for sql in QUERIES]

    def publish(label, statements):
        with duckdb.connect() as db:
            db.execute("LOAD ducklake")
            db.execute(f"ATTACH 'ducklake:{work}/metadata.db' AS lake "
                       f"(DATA_PATH '{work}/tables/', DATA_INLINING_ROW_LIMIT 0)")
            for statement in statements:
                db.execute(statement)
            db.execute("DETACH lake")
        commit = cli("commit", "-m", label)
        local = work / ".fdl" / "commits" / commit
        package = (local / "datapackage.json").read_bytes()
        tables = [r for r in json.loads(package)["resources"] if r.get("type") == "table"]
        assert {r["name"] for r in tables} == {"main.shops", "main.sales", "main.blank"}
        with duckdb.connect() as db:
            db.execute("LOAD iceberg")
            for table in tables:
                assert "path" not in table and "fdl:files" not in table
                name = table["name"]
                location = local / "catalog" / name / "metadata/v1.metadata.json"
                db.sql("SELECT * FROM iceberg_scan(?)", params=[str(location)]).create_view(name)
            for query in queries:
                rows = db.execute(query["sql"])
                columns = [d[0] for d in rows.description]
                query[label] = [dict(zip(columns, row)) for row in rows.fetchall()]
        cli("publish")
        entries = json.loads((site / "datapackage.json").read_text())["resources"]
        entry, = [row for row in entries if row["fdl:commit"] == commit]
        assert entry["name"] and "fdl:version" not in entry
        assert entry["path"] == f"datapackage-{commit}.json"
        assert (site / entry["path"]).read_bytes() == package
        assert list((site / "catalog" / commit / "main.sales").rglob("*.puffin"))

    publish("first", [
        "CREATE TABLE lake.main.shops AS SELECT * FROM (VALUES "
        "(1,'North'), (2,'South'), (3,'West')) t(id,region)",
        "CREATE TABLE lake.main.blank(n INTEGER)",
        "CREATE TABLE lake.main.sales AS SELECT * FROM (VALUES "
        "(1,1,30), (2,2,500), (3,2,20), (4,1,10), (5,2,5), (6,3,15)) t(id,shop_id,amount)",
        "DELETE FROM lake.main.sales WHERE id = 2",
    ])
    shutil.copyfile(site / "datapackage.json", root / "first.json")
    publish("second", [
        "UPDATE lake.main.shops SET region = 'East' WHERE id = 1",
        "DELETE FROM lake.main.sales WHERE id = 1",
    ])
    shutil.copyfile(root / "first.json", site / "first.json")
    (site / "reference.json").write_text(json.dumps({"queries": queries}, indent=2) + "\n")
    # Skip builder backups and source delete files.
    # Iceberg readers use the Puffin deletion vectors under catalog/.
    assert not (site / "rest/v1").exists()
    shutil.copytree(site, output, ignore=shutil.ignore_patterns("commits", "*-delete.parquet"))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        generate(Path(tmp).resolve(), Path(sys.argv[1]).resolve(), Path(sys.argv[2]))
