"""Run after pnpm --dir packages/files prepare, with Python DuckDB installed."""

import json
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb


def relation(folder, files):
    return subprocess.check_output(
        [
            "node",
            "--input-type=module",
            "-e",
            """
import { open, tableFiles } from "./dist/index.js";
import { fileStore, parquetRelation } from "./dist/node.js";
const [root, files] = process.argv.slice(1);
const legacy = JSON.parse(files);
const version = legacy
  ? { manifest: { resources: [{ name: "sales", "fdl:files": legacy }] } }
  : await open(fileStore(root));
const source = tableFiles(version, "sales");
console.log(parquetRelation(root, source));
""",
            str(folder),
            json.dumps(files),
        ],
        cwd=Path(__file__).resolve().parents[1],
        text=True,
    )


def reject(sql):
    try:
        db.execute(sql).fetchall()
    except (duckdb.InvalidInputException, duckdb.BinderException):
        return
    raise AssertionError("Invalid mirror accepted")


db = duckdb.connect()
fixture = Path(__file__).resolve().parents[3] / "test/v2/fixture"
sales = relation(fixture, None)
assert db.execute(f"SELECT id FROM {sales} ORDER BY id").fetchall() == [
    (3,),
    (4,),
    (5,),
    (6,),
]

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    # Two physical files, each with a real file_row_number column and an independent delete.
    files = []
    for i in range(2):
        key = f"{i}.parquet"
        db.execute(
            f"COPY (SELECT i + {i * 3} AS file_row_number FROM range(3) t(i)) TO ?",
            [str(root / key)],
        )
        files.append(dict(path=key, rows=3, deletes=dict(path=f"d{i}.parquet", rows=1)))
        db.execute(
            f"COPY (SELECT {i}::BIGINT AS pos) TO ?", [str(root / f"d{i}.parquet")]
        )
    query = "SELECT * FROM " + relation(root, files) + " ORDER BY file_row_number"
    assert db.execute(query).fetchall() == [(1,), (2,), (3,), (5,)]
    db.execute("SET preserve_insertion_order=false")
    reject(query)
    db.execute("SET preserve_insertion_order=true")
    files[0]["rows"] = 4
    reject("SELECT * FROM " + relation(root, files))
    files[0]["rows"] = 3
    files[0]["deletes"]["rows"] = 2
    bad = "SELECT * FROM " + relation(root, files)
    for values in [
        "(NULL),(1)",
        "(1),(1)",
        "(-1),(1)",
        "(3),(1)",
        "(1)",
        "('0'),('1')",
    ]:
        db.execute(
            f"COPY (SELECT * FROM (VALUES {values}) t(pos)) TO ?",
            [str(root / "d0.parquet")],
        )
        reject(bad)
