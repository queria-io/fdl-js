import assert from "node:assert/strict";
import test from "node:test";
import { releaseVersion } from "./release.mjs";

const history = [
  "0.9.9",
  "0.10.0-next.3",
  "0.10.0-next.11",
  "0.10.0-next.2",
  "0.10.0-next.20.extra",
  "0.10.1-next.99",
];

test("increments the highest published counter for this base only", () => {
  assert.equal(releaseVersion("0.10.0", "next", history), "0.10.0-next.12");
  assert.equal(releaseVersion("0.11.0", "next", history), "0.11.0-next.0");
});
test("starts a new preview series for the first stable major", () => {
  const releases = ["0.35.0", "0.36.0-next.0"];
  assert.equal(releaseVersion("1.0.0", "next", releases), "1.0.0-next.0");
  releases.push("1.0.0-next.0");
  assert.equal(releaseVersion("1.0.0", "latest", releases), "1.0.0");
});
test("only explicit latest selects the stable version", () => {
  assert.equal(releaseVersion("0.10.0", "latest", history), "0.10.0");
  for (const channel of ["", undefined, "beta"])
    assert.throws(() => releaseVersion("0.10.0", channel, history));
});
test("rejects invalid versions, duplicates, rollbacks and missing history", () => {
  for (const base of ["v1.0.0", "1.2", "1.00.1", "1.0.0-next.0", "0.9.9", "0.9.8", "1.2.3;"]) {
    for (const channel of ["next", "latest"])
      assert.throws(() => releaseVersion(base, channel, history));
  }
  for (const data of [null, [], {}, [1]])
    assert.throws(() => releaseVersion("1.0.0", "next", data));
});
