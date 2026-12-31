# SQL snapshot checks

Run from the repository root with Node 24 and pnpm.

```sh
pnpm install --frozen-lockfile
pnpm test:v2
pnpm exec vite --host 127.0.0.1 --port 52793 --strictPort
```

Open http://127.0.0.1:52793/test/v2/browser.html and check for PASS and 20 comparisons. Stop Vite. With Wrangler 4.173.1 on PATH and Cloudflare development credentials, start a temporary preview after the same build.

```sh
pnpm test:worker --ip 127.0.0.1 --port 18179 --remote
# In a second shell
curl -fsS http://127.0.0.1:18179/
```

Check for HTTP 200, ok=true and 20 comparisons. Stop Wrangler with x. Use --local in place of --remote for local workerd. The remote preview uploads the synthetic fixture and code to Cloudflare. It needs no production bindings.

[check.mjs](check.mjs) replaces the release list after the first read. It runs four SQL statements for each connection and compares ordered results to [DuckDB output](fixture/reference.json). The join ranks regions by sales of at least 10.

| Connection | Release | Top two regions and totals |
| --- | --- | --- |
| Existing latest after update, explicit version, commit, direct catalog | 1.0.0 | North 40, South 20 |
| Newly opened latest | 1.0.1 | South 20, West 15 |

The full sales scans exclude ID 2, then IDs 1 and 2. The empty table retains column n. A missing table must fail. Chromium 160, local workerd and a Cloudflare remote preview each matched all 20 comparisons with 122 injected fetch calls. The fixture serves HEAD and byte ranges in memory. These counts do not measure external HTTP traffic, CDN latency, CORS or production authentication.

## Regenerate the fixture

Build the [FDL CLI](https://github.com/queria-io/fdl/tree/bea8517e5285ec9e9eaf29c6c7d89900b48b76d4) and install DuckLake and Iceberg extensions for DuckDB 2.0.1. Choose an output directory that does not exist.

```sh
uv run --no-project --with duckdb==2.0.1 python test/v2/generate.py /path/to/fdl /fresh/output
```

The script publishes only to a temporary local directory and uses DuckDB iceberg_scan on each committed snapshot for expected rows. Replace fixture/ as a unit because commit IDs change. Run pnpm test:v2 again to embed the new files. DuckDB is only required to regenerate the reference.
