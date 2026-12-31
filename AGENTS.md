# Working on FDL JS

Read the [package reader design](design/package-reader.md) ([日本語](design/package-reader.ja.md)) before changing package resolution, metadata, table access or package exports. Check the [README](README.md), [exports](package.json) and [resolver](src/repo.ts) for current behavior.

Keep both design documents in sync when a decision changes. Record remaining work separately from verified behavior. For implementation changes, run `pnpm typecheck`, `pnpm test`, `pnpm check` and `pnpm build`. Confirm the public exports in the packed package when changing its entry points.
