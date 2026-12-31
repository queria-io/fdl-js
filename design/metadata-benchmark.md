# Static metadata prefetch measurements

Run `pnpm build`, then bundle `test/metadata-bench.mjs` as a browser module or import it from an isolated test worker. In a secure context call `await measure(i, prefetchMetadata)` with case indices 0–3. In each of three rounds run both boolean values, alternating the first value by round and case. Each call opens a fresh connection and executes the query twice. Compare commit, count and ordered JSON digest across all results. The digest converts bigint to strings. The queries have no ORDER BY, so this checks the observed order for these releases only.

The final run compared the same build with prediction disabled and enabled. Each time is a median in milliseconds, from before connect through materialization of the first result. Calls and decoded response body bytes count SDK fetches, excluding browser preflights and headers. CDN and transport caches were uncontrolled. All 96 query results matched within their case. Peak concurrent table and manifest fetches increased from one to three. Request counts and body sizes below were the same with and without prefetch on both platforms.

| Case | Browser off / on | Remote worker off / on | Calls | Bytes |
| --- | ---: | ---: | ---: | ---: |
| 0. Municipality codes, 1,965 rows | 642 / 383 | 567 / 360 | 6 | 66,702 |
| 1. First 100 land prices | 677 / 428 | 597 / 384 | 9 | 635,541 |
| 2. First 100 for 2026 | 719 / 533 | 725 / 522 | 51 | 638,901 |
| 3. 100 after offset 20,480 | 669 / 469 | 571 / 363 | 9 | 635,541 |

The browser used a headless runtime, version 160.0.8195.19. The remote worker ran at NRT via a temporary preview, using public HTTP reads. The repeat was within the same invocation. Both modes needed zero repeat requests. Browser repeat medians were 1–5 ms. The worker clock reported zero elapsed milliseconds without I/O, which does not measure CPU time. These measurements do not cover other layouts, cross-request cache hits or a production HTTP endpoint.

Pinned inputs:

- lg_code 1.2.0, 01a2c026-a2aa-77aa-b273-aba3be7f59da
- reinfolib 1.4.2, 01a2c47b-756e-771a-a0ac-bfef4805867e
