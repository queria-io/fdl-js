import { expect, it } from "vitest";
import { attachSql } from "../src/duckdb.js";

it("attaches one commit through its static REST catalog, with names and URLs quoted", () => {
  const commit = "01a2a703-c2da-75ed-b76d-cd4e0c28daa3";
  const expected =
    `ATTACH 'it''s "x"' AS "it's ""x""" (TYPE iceberg, ` +
    `ENDPOINT 'https://example.org/o''lake/rest/${commit}', ` +
    `AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none')`;
  expect(attachSql(`it's "x"`, "https://example.org/o'lake/", { commit })).toBe(expected);
  expect(attachSql(`it's "x"`, "https://example.org/o'lake", { commit })).toBe(expected);
});
