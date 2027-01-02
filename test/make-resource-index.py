"""Build the small local REST fixture with FDL 0.57 (fdl on PATH)."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

fixture = Path(__file__).resolve().parent / "fixture/resource-index"
payload = b"fixture\n"
digest = hashlib.sha256(payload).hexdigest()
with tempfile.TemporaryDirectory() as tmp:
    site = Path(tmp) / "site"
    work = Path(tmp) / "work"
    work.mkdir()
    site.mkdir()

    def fdl(*args):
        subprocess.run(["fdl", *args], cwd=work, check=True, env=dict(os.environ, FDL_AUTHOR_NAME="Test"))

    fdl("init", "--name", "reports")
    fdl("host", "add", site, "--url", "https://example.org/reports/")
    package = work / "datapackage.json"
    doc = json.loads(package.read_text())
    doc["licenses"] = ["CC0-1.0"]
    package.write_text(json.dumps(doc))
    (work / "build.sql").write_text(f"""
        CREATE SCHEMA fdl;
        CREATE TABLE fdl.resources AS
        SELECT name, path, 'text/plain' AS mediatype, n::BIGINT AS bytes, 'sha256:{digest}' AS hash
        FROM (VALUES
            ('files/reader''s guide.txt', 'assets/{digest}', 8),
            ('removed', 'assets/{digest}', 8),
            ('ambiguous', 'assets/{digest}', 8),
            ('ambiguous', 'assets/{digest}', 8),
            ('invalid', 'https://elsewhere.example/assets/{digest}', 8),
            ('short', 'assets/{digest}', 7)
        ) t(name, path, n);
        DELETE FROM fdl.resources WHERE name='removed';
    """)
    fdl("sql", "build.sql")
    fdl("publish", "-m", "Fixture")
    for src in site.rglob("*"):
        key = src.relative_to(site)
        if src.is_file() and (
            src.name.startswith("datapackage") or src.name in {"resources", "config"}
            or src.suffix in {".avro", ".puffin", ".parquet"}
        ):
            if src.name.endswith("-delete.parquet"):
                continue  # Iceberg publishes the deletion vector as Puffin.
            target = fixture / key
            target.parent.mkdir(exist_ok=True, parents=True)
            shutil.copyfile(src, target)

# Format the checked-in JSON, then pin the bytes that the SDK will read.
releases = fixture / "datapackage.json"
index = json.loads(releases.read_text())
release = index["resources"][0]
manifest = fixture / release["path"]
subprocess.run(["pnpm", "exec", "oxfmt", manifest], check=True)
release["hash"] = "sha256:" + hashlib.sha256(manifest.read_bytes()).hexdigest()
releases.write_text(json.dumps(index, indent=2) + "\n")
