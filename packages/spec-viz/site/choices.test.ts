import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "../extract/coverage-sections.ts";
import { choiceTable, type PageChoiceTable, pickedRow, sectionTables } from "./choices.ts";

const markdown = (rows: string[]) =>
  ["## 切り替え", "", "| 状態 | 値 | 結果 |", "| --- | --- | --- |", ...rows, "", "| a |", "| --- |", "| b |"].join(
    "\n",
  );
const rows = [
  "| 平文 | `true` | 切り替える |",
  "| 平文 | `false` | エラー |",
  "| TLS | `true` または `false` | エラー |",
];
const sectionOf = (lines: string[]) => coverageSections(markdown(lines), "m/a.md").sections[0];

describe("sectionTables", () => {
  it("names the tables of a section by the section's id, numbered from the second", () => {
    // GIVEN
    const section = sectionOf(rows);
    if (!section) throw new Error("no section");

    // WHEN
    const result = sectionTables(section).map((table) => table.id);

    // THEN
    expect(result).toEqual(["m/a.md#切り替え", "m/a.md#切り替え 2"]);
  });
});

describe("choiceTable", () => {
  const read = (lines: string[], inputs = ["状態", "値"]) => {
    const section = sectionOf(lines);
    const table = section && sectionTables(section)[0];
    if (!table) throw new Error("no table");
    return choiceTable(table.id, table.table, { title: "", inputs }, 10);
  };

  it("reads the values to choose from each column, a cell with または standing for each of its values", () => {
    // WHEN
    const result = read(rows);

    // THEN
    expect("table" in result && result.table.inputs).toEqual([
      { column: 0, options: ["平文", "TLS"] },
      { column: 1, options: ["`true`", "`false`"] },
    ]);
    expect("table" in result && result.table.at).toBe(13);
  });

  it("lists each choice that picks no row or more than one, as a row added to the table makes it", () => {
    // WHEN
    const result = read([...rows, "| Unix ソケット | `true` | 切り替える |", "| 平文 | `true` | エラー |"]);

    // THEN
    expect(result).toEqual({
      errors: ["choosing 平文 and `true` picks 2 rows", "choosing Unix ソケット and `false` picks 0 rows"],
    });
  });

  it("lists a column of the choice the table does not have", () => {
    // WHEN
    const result = read(rows, ["状態", "tls"]);

    // THEN
    expect(result).toEqual({ errors: ["the table has no column tls"] });
  });
});

describe("pickedRow", () => {
  it("picks the row of the chosen values once a value of each column is chosen", () => {
    // GIVEN
    const read = (() => {
      const section = sectionOf(rows);
      const table = section && sectionTables(section)[0];
      if (!table) throw new Error("no table");
      return choiceTable(table.id, table.table, { title: "", inputs: ["状態", "値"] }, 0);
    })();
    if (!("table" in read)) throw new Error("not read");
    const table: PageChoiceTable = read.table;

    // WHEN
    const result = [pickedRow(table, ["TLS", "`false`"]), pickedRow(table, ["平文", undefined])];

    // THEN
    expect(result).toEqual([2, undefined]);
  });
});
