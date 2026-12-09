import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import type { BandModel } from "../extract/band-model.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { modelPlace, sectionIndex } from "./section-index.ts";

const byteTable = ["| 欄 | 大きさ | 意味 |", "| --- | --- | --- |", "| 長さ | 3 | 本体の長さ |"].join("\n");

function specRoot(): string {
  const root = mkdtempSync(join(tmpdir(), "spec-"));
  mkdirSync(join(root, "002_conn"), { recursive: true });
  writeFileSync(
    join(root, "002_conn/a.md"),
    ["# 題", "", byteTable, "", "## 流れ", "", "### 例", "", byteTable].join("\n"),
  );
  return root;
}

describe("sectionIndex", () => {
  it("gives the headings of a document, the section of each byte table, the sections holding one and the section of a line", () => {
    // GIVEN
    const index = sectionIndex(specRoot());

    // WHEN
    const result = {
      headings: index.headings("002_conn/a.md").map(({ id }) => id),
      tables: [index.tableSection("002_conn/a.md#1"), index.tableSection("002_conn/a.md#2")],
      has: [index.hasTable("002_conn/a.md#2"), index.hasTable("002_conn/a.md#3")],
      holds: [index.holdsTable("002_conn/a.md#例"), index.holdsTable("002_conn/a.md#流れ")],
      line: index.sectionAt("002_conn/a.md", 10),
    };

    // THEN
    expect(result).toEqual({
      headings: ["002_conn/a.md#流れ", "002_conn/a.md#例"],
      tables: ["002_conn/a.md#", "002_conn/a.md#例"],
      has: [true, false],
      holds: [true, false],
      line: "002_conn/a.md#例",
    });
  });

  it("gives the line a byte table starts at, 0 for a table the specification does not have", () => {
    // GIVEN
    const index = sectionIndex(specRoot());

    // WHEN
    const result = ["002_conn/a.md#2", "002_conn/a.md#3", "002_conn/none.md#1"].map(index.tableLine);

    // THEN
    expect(result).toEqual([11, 0, 0]);
  });

  it("puts a table and a line of a document it cannot read above the document's first heading", () => {
    // GIVEN
    const index = sectionIndex(specRoot());

    // WHEN
    const result = {
      headings: index.headings("002_conn/none.md"),
      table: index.tableSection("002_conn/none.md#1"),
      unknown: index.tableSection("002_conn/a.md#9"),
      line: index.sectionAt("002_conn/none.md", 3),
    };

    // THEN
    expect(result).toEqual({
      headings: [],
      table: "002_conn/none.md#",
      unknown: "002_conn/a.md#",
      line: "002_conn/none.md#",
    });
  });
});

describe("modelPlace", () => {
  const index = sectionIndex(specRoot());
  const model = (fields: Partial<ModelDiagram>): ModelDiagram => ({
    id: "conn/m.md",
    module: "conn",
    from: ["002_conn/a.md#流れ", "002_conn/a.md#例"],
    kind: "flowchart",
    source: "",
    ...fields,
  });

  it("places a model at its first section, and a table with the header of a byte table as a byte table", () => {
    // GIVEN
    const models = [
      model({ kind: "table", source: byteTable }),
      model({ kind: "table", source: "| 名前 | 値 |\n| --- | --- |" }),
    ];

    // WHEN
    const result = models.map((one) => modelPlace(one, index));

    // THEN
    const place = { model: "conn/m.md", module: "conn", section: "002_conn/a.md#流れ" };
    expect(result).toEqual([
      { ...place, byteTable: true, tableSections: [] },
      { ...place, byteTable: false, tableSections: [] },
    ]);
  });

  it("gives a band the sections of the byte tables its rows and the rows of its examples draw", () => {
    // GIVEN
    const band = {
      rows: [{ table: "002_conn/a.md#2" }, { name: "x" }],
      examples: [{ rows: [{ table: "002_conn/a.md#1" }], values: [], lit: [], brackets: [], links: [] }],
    } as unknown as BandModel;

    // WHEN
    const result = modelPlace(model({ kind: "band", band }), index);

    // THEN
    expect(result).toEqual({
      model: "conn/m.md",
      module: "conn",
      section: "002_conn/a.md#流れ",
      byteTable: false,
      tableSections: ["002_conn/a.md#例", "002_conn/a.md#"],
    });
  });
});
