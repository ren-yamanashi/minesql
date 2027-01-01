import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { places } from "../ddl-questions/places";
import { LockTable } from "./lock-table";
import { LOCKS } from "./locks";

/** The cells of each row of the table, without the row of the names. */
const cells = renderToStaticMarkup(<LockTable />)
  .split("<tr>")
  .slice(2)
  .map((row) => row.split(/<t[hd][^>]*>/).slice(1))
  .map((row) => row.map((cell) => cell.replaceAll(/<[^>]*>/g, "")));

const [BOTH, READ, NONE, ERROR] = ["読み取りと書き込み", "読み取りだけ", "どちらも許さない", "エラー"];

describe("LockTable", () => {
  it("LOCK=NONE は、書き込みを許せない方式だけでエラーにする", () => {
    // THEN
    expect(cells.filter((row) => row.length === 5).map(([name, , ...under]) => [name, ...under])).toEqual([
      ["INSTANTALGORITHM を指定しない", BOTH, READ, NONE],
      ["INPLACE", BOTH, READ, NONE],
      ["INPLACE足した AUTO_INCREMENT のカラムをキーに含むインデックスがある", ERROR, READ, NONE],
      ["COPY", ERROR, READ, NONE],
    ]);
  });

  it("LOCK=DEFAULT か指定なしでは、方式ごとに許せる操作をすべて許す", () => {
    // GIVEN
    const rule = places.rules.ruleOf("allowed-operations");
    if (rule?.shape !== "ordered-trial") throw new Error("no ordered trial: allowed-operations");
    const [copy, autoIncrement] = rule.cases.map(({ then }) => String(then));

    // WHEN
    const allowed = cells.map(([, first]) => first);

    // THEN
    expect(allowed).toEqual([BOTH, BOTH, BOTH, READ, expect.stringMatching(new RegExp(`^${READ}`))]);
    expect([copy, autoIncrement].every((text) => text.startsWith(READ))).toBe(true);
    expect(rule.otherwise).toContain(BOTH);
  });

  it("ALGORITHM=INSTANT を指定すると、LOCK=DEFAULT の外の値を 1 つのセルでエラーにする", () => {
    // THEN
    expect(cells[1]).toHaveLength(3);
    expect(cells[1][0]).toContain("ALGORITHM=INSTANT を指定する");
    expect(cells[1][2]).toContain("ALGORITHM=INSTANT と一緒に指定すると、エラー");
  });

  it("LOCK の値は、モデルの表の行と同じ", () => {
    // GIVEN
    const rule = places.rules.ruleOf("lock-clause");
    if (rule?.shape !== "lookup") throw new Error("no lookup: lock-clause");

    // THEN
    const named = LOCKS.map((lock) => `\`LOCK=${lock}\``);
    expect(rule.rows.map(({ key }) => key[0])).toEqual([...named, "`LOCK=DEFAULT` か指定なし"]);
  });
});
