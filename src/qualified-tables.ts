import type { tokenizeSql } from "squirreling";
import { FdlError } from "./repo.js";

/** Squirreling accepts one identifier per table. Keep column references and literals intact. */
export function qualifiedTableEdits(tokens: ReturnType<typeof tokenizeSql>) {
  return tokens.flatMap((token, i) => {
    if (token.type !== "keyword" || (token.value !== "FROM" && token.value !== "JOIN")) return [];
    const catalog = tokens[i + 1];
    const schema = tokens[i + 3];
    const table = tokens[i + 5];
    if (
      catalog?.type !== "identifier" ||
      tokens[i + 2]?.type !== "dot" ||
      schema?.type !== "identifier" ||
      tokens[i + 4]?.type !== "dot" ||
      table?.type !== "identifier" ||
      tokens[i + 6]?.type === "dot"
    )
      return [];

    const parts = [catalog.value, schema.value, table.value];
    // A literal dot inside a component would change the reader or namespace after routing.
    if (parts.some((name) => !name || name.includes(".")))
      throw new FdlError("Expected three nonempty table name components without embedded dots");
    return [
      {
        start: catalog.positionStart,
        end: table.positionEnd,
        text: '"' + parts.join(".").replaceAll('"', '""') + '"',
      },
    ];
  });
}
