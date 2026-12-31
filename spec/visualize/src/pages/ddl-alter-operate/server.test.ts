import { describe, expect, it } from "vite-plus/test";
import { maxRecord, type Table, tableOf, typeText, valueText } from "./server";

describe("maxRecord", () => {
  // The header of 5 bytes, the ID of the transaction of 6, the roll pointer of 7, and two columns of 4
  const FIXED = 5 + 6 + 7 + 4 + 4;

  it.each<[string, Table, number]>([
    ["a length in 1 byte up to 255 bytes", tableOf(63), FIXED + 252 + 1],
    ["a length in 2 bytes past 255 bytes", tableOf(64), FIXED + 256 + 2],
    ["the row version in 1 byte once there is one", { ...tableOf(10), rowVersion: 1 }, FIXED + 40 + 1 + 1],
  ])("counts %s", (_, table, expected) => {
    // WHEN
    const bytes = maxRecord(table);

    // THEN
    expect(bytes).toBe(expected);
  });

  it("leaves out the columns that INSTANT has dropped", () => {
    // GIVEN
    const table = tableOf(10);
    const columns = table.columns.map((column) => (column.name === "c" ? { ...column, droppedAt: 1 } : column));

    // WHEN
    const bytes = maxRecord({ ...table, columns, rowVersion: 1 });

    // THEN
    expect(bytes).toBe(FIXED + 1);
  });
});

describe("the texts of the picture", () => {
  it("writes the types as a statement has them", () => {
    // WHEN
    const texts = [typeText({ kind: "INT" }), typeText({ kind: "VARCHAR", length: 10 })];

    // THEN
    expect(texts).toEqual(["INT", "VARCHAR(10)"]);
  });

  it("tells an empty string from a number and from other strings", () => {
    // WHEN
    const texts = [valueText(0), valueText("x"), valueText("")];

    // THEN
    expect(texts).toEqual(["0", "'x'", "空文字列"]);
  });
});
