#!/usr/bin/env bash
# Install the tarball away from this checkout so dev dependencies cannot mask a missing import.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
if [[ $# -eq 1 ]]; then
  cp "$1" "$tmp/package.tgz"
else
  export EXPECT_FILES=1
  pnpm pack --pack-destination "$tmp"
fi
# A historical resolver-only tarball can still be selected by the release workflow.
if [[ $# -eq 0 ]] || tar -tzf "$tmp"/*.tgz | grep -x 'package/dist/sql.js' > /dev/null; then
  node test/v2/embed.mjs
  cp test/v2/{check,run,files}.mjs "$tmp/"
fi
cd "$tmp"
echo '{"private":true}' > package.json
npm install --ignore-scripts --no-audit --no-fund ./*.tgz
node --input-type=module <<'JS'
import assert from 'node:assert/strict'
import { existsSync, readFileSync, readdirSync } from 'node:fs'
import { registerHooks } from 'node:module'

const loaded = new Set()
const hook = registerHooks({
  load(url, context, next) {
    if (url.includes('/@queria-io/fdl/dist/files/')) loaded.add(url)
    return next(url, context)
  },
})
const sdk = await import('@queria-io/fdl')
assert.equal(loaded.size, 0, 'the SQL entry point must not load file readers')

const dir = 'node_modules/@queria-io/fdl'
const pkg = JSON.parse(readFileSync(dir + '/package.json', 'utf8'))
if (process.env.EXPECT_FILES === '1' || existsSync(dir + '/dist/files/index.js')) {
  assert.deepEqual(Object.keys(pkg.exports), ['.', './files', './mirror'])
  const files = await import('@queria-io/fdl/files')
  const mirrorUrl = import.meta.resolve('@queria-io/fdl/mirror')
  assert.ok(loaded.has(import.meta.resolve('@queria-io/fdl/files')))
  assert.ok(!loaded.has(mirrorUrl), 'file reads must not load the Node mirror')
  const mirror = await import('@queria-io/fdl/mirror')
  assert.ok(loaded.has(mirrorUrl))
  assert.equal(typeof files.open, 'function')
  assert.equal(typeof mirror.mirror, 'function')
  assert.equal(files.mirror, undefined)
  assert.equal(files.ExpiredError, sdk.ExpiredError)
} else {
  assert.deepEqual(Object.keys(pkg.exports), ['.'])
}
hook.deregister()
if (existsSync('run.mjs')) {
  assert.deepEqual(Object.keys(sdk).sort(), ['ExpiredError','FdlError','connect','connectCatalog','icebergResolver','metadataCache','resolve','versions'])
  await import('./run.mjs')
} else {
  assert.deepEqual(Object.keys(sdk).sort(), ['ExpiredError', 'FdlError', 'resolve', 'versions'])
  for (const key of ['dependencies', 'peerDependencies', 'optionalDependencies'])
    assert.deepEqual(Object.keys(pkg[key] ?? {}), [])
  assert.deepEqual(readdirSync(dir + '/src').sort(), ['index.ts', 'repo.ts'])
  assert.deepEqual(readdirSync(dir + '/dist').filter(f => f.endsWith('.js')).sort(), ['index.js','repo.js'])
}
await assert.rejects(import('@queria-io/fdl/sql'), { code: 'ERR_PACKAGE_PATH_NOT_EXPORTED' })
JS
