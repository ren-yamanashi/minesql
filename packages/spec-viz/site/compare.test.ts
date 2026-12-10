import { describe, expect, it } from "vite-plus/test";
import { defaultColumns } from "../c4/texts-yaml-parts.ts";
import { coverageSections } from "../extract/coverage-sections.ts";
import { heldDrawings, pageCompare, pageHeldDrawings } from "./compare.ts";

const sectionOf = (lines: string[]) =>
  coverageSections(["# 題", "", "## 節", "", ...lines].join("\n"), "m/a.md").sections[0];

const headed = sectionOf([
  "- MySQL での仕様",
  "  - a",
  "    - a1",
  "  - b",
  "- MineSQL 特有の仕様",
  "  - c",
  "",
  "| 欄 | 値 |",
  "| --- | --- |",
  "| x | 1 |",
  "",
  "- MySQL での仕様 (鍵)",
  "  - d",
  "- MineSQL 特有の仕様",
  "  - e",
  "- MineSQL 特有の仕様",
  "  - f",
]);

describe("pageCompare", () => {
  it("lays each column's items beside the other's, a right column going beside the left one before it", () => {
    // WHEN
    const result = headed && pageCompare(headed, { columns: defaultColumns }, new Set(), 100, new Set());

    // THEN
    expect(result).toEqual({
      id: "m/a.md#節 (compare)",
      section: "m/a.md#節",
      at: 105,
      columns: defaultColumns,
      rows: [
        {
          left: [
            {
              kind: "items",
              items: [
                { text: "a", children: [{ text: "a1", children: [] }] },
                { text: "b", children: [] },
              ],
            },
          ],
          right: [{ kind: "items", items: [{ text: "c", children: [] }] }],
        },
        {
          left: [{ kind: "items", subtitle: "鍵", items: [{ text: "d", children: [] }] }],
          right: [{ kind: "items", items: [{ text: "e", children: [] }] }],
        },
        { left: [], right: [{ kind: "items", items: [{ text: "f", children: [] }] }] },
      ],
      texts: [
        "MySQL での仕様",
        "MineSQL 特有の仕様",
        "MySQL での仕様 (鍵)",
        "MineSQL 特有の仕様",
        "MineSQL 特有の仕様",
        "a",
        "a1",
        "b",
        "c",
        "d",
        "e",
        "f",
      ],
    });
  });

  it("leaves out the items omitted with those nested in them, and a column whose items all are, title and all", () => {
    // GIVEN
    const omitted = new Set(["a", "c", "MySQL での仕様 (鍵)"]);

    // WHEN
    const result = headed && pageCompare(headed, { columns: defaultColumns }, omitted, 0, new Set());

    // THEN
    expect(result).toMatchObject({
      at: 5,
      rows: [
        { left: [{ items: [{ text: "b" }] }], right: [] },
        { left: [], right: [{ items: [{ text: "e" }] }] },
        { left: [], right: [{ items: [{ text: "f" }] }] },
      ],
      texts: ["MySQL での仕様", "MineSQL 特有の仕様", "MineSQL 特有の仕様", "b", "e", "f"],
    });
  });

  it("lays a section without titles of columns out as its rows say: items, a drawing of the page and a table", () => {
    // GIVEN
    const section = sectionOf(["- p", "  - p1", "- q", "", "| 欄 | 値 |", "| --- | --- |", "| x | 1 |"]);
    const texts = {
      columns: ["前", "後"] as [string, string],
      rows: [
        { left: [{ item: "p" }], right: [{ drawing: "m/f.md" }] },
        { left: [{ table: "m/a.md#節" }], right: [{ item: "q" }] },
      ],
    };

    // WHEN
    const result = section && pageCompare(section, texts, new Set(["p1"]), 0, new Set(["m/f.md"]));

    // THEN
    expect(result).toMatchObject({
      at: 5,
      columns: ["前", "後"],
      rows: [
        { left: [{ kind: "items", items: [{ text: "p", children: [] }] }], right: [{ kind: "drawing", id: "m/f.md" }] },
        {
          left: [{ kind: "table", id: "m/a.md#節", header: ["欄", "値"], rows: [["x", "1"]] }],
          right: [{ kind: "items", items: [{ text: "q", children: [] }] }],
        },
      ],
      texts: ["p", "q"],
    });
  });

  it("splits the items nested in an item around the table it holds when the table's cell follows the item's", () => {
    // GIVEN
    const section = sectionOf([
      "- p は次のとおり",
      "  - p1",
      "",
      "  | 欄 | 値 |",
      "  | --- | --- |",
      "  | x | 1 |",
      "  - p2",
      "    - p3",
      "  - p4",
    ]);
    const texts = { columns: defaultColumns, rows: [{ left: [{ item: "p は" }, { table: "m/a.md#節" }], right: [] }] };

    // WHEN
    const result = section && pageCompare(section, texts, new Set(["p4"]), 0, new Set());

    // THEN
    expect(result).toMatchObject({
      rows: [
        {
          left: [
            { kind: "items", items: [{ text: "p は次のとおり", children: [{ text: "p1", children: [] }] }] },
            { kind: "table", id: "m/a.md#節" },
            { kind: "items", nested: true, items: [{ text: "p2", children: [{ text: "p3", children: [] }] }] },
          ],
          right: [],
        },
      ],
      texts: ["p は次のとおり", "p1", "p2", "p3"],
    });
  });

  it("keeps the items nested in an item whole when the table next to it is not the item's or comes before it", () => {
    // GIVEN
    const section = sectionOf(["- p", "  - p1", "- q", "", "| 欄 | 値 |", "| --- | --- |", "| x | 1 |"]);
    const texts = {
      columns: defaultColumns,
      rows: [{ left: [{ item: "p" }, { table: "m/a.md#節" }], right: [{ table: "m/a.md#節" }, { item: "p" }] }],
    };

    // WHEN
    const result = section && pageCompare(section, texts, new Set(), 0, new Set());

    // THEN
    const item = { kind: "items", items: [{ text: "p", children: [{ text: "p1", children: [] }] }] };
    expect(result).toMatchObject({ rows: [{ left: [item, { kind: "table" }], right: [{ kind: "table" }, item] }] });
  });

  it("returns why it cannot: an item, a drawing or a table the section and the page do not have", () => {
    // GIVEN
    const section = sectionOf(["- p"]);
    const texts = {
      columns: defaultColumns,
      rows: [{ left: [{ item: "z" }, { drawing: "m/g.md" }], right: [{ table: "m/a.md#節 2" }] }],
    };

    // WHEN
    const result = section && pageCompare(section, texts, new Set(), 0, new Set());

    // THEN
    expect(result).toEqual({
      errors: [
        "no one item starts with z",
        "m/g.md is not a drawing of the page",
        "m/a.md#節 2 is not a table of the section",
      ],
    });
  });

  it("takes the items that start with the specification's title words under the columns of the site's title words", () => {
    // GIVEN
    const section = sectionOf(["- MySQL での仕様 (鍵)", "  - a", "- MySQL での仕様", "  - b"]);
    const written = { columns: ["MySQL での仕様", "MineSQL 特有の仕様"] as [string, string] };

    // WHEN
    const result = section && pageCompare(section, { columns: defaultColumns }, new Set(), 0, new Set());
    const unmatched = section && pageCompare(section, written, new Set(), 0, new Set());

    // THEN
    expect(defaultColumns).toEqual(["MySQL の仕様", "MineSQL の仕様"]);
    expect(result).toMatchObject({
      rows: [{ left: [{ subtitle: "鍵", items: [{ text: "a" }] }] }, { left: [{ items: [{ text: "b" }] }] }],
      texts: ["MySQL での仕様 (鍵)", "MySQL での仕様", "a", "b"],
    });
    expect(unmatched).toEqual({ errors: ["no items to lay out"] });
  });

  it("returns why it cannot when no item is under a title of a column", () => {
    // GIVEN
    const section = sectionOf(["- MySQL と同じ", "  - a"]);

    // WHEN
    const result = section && pageCompare(section, { columns: defaultColumns }, new Set(), 0, new Set());

    // THEN
    expect(result).toEqual({ errors: ["no items to lay out"] });
  });
});

describe("heldDrawings", () => {
  it("lists the drawings the cells hold, of every section laid side by side", () => {
    // GIVEN
    const section = sectionOf(["- p"]);
    const texts = { columns: defaultColumns, rows: [{ left: [{ drawing: "m/f.md" }], right: [{ drawing: "m_2" }] }] };
    const compare = section && pageCompare(section, texts, new Set(), 0, new Set(["m/f.md", "m_2"]));

    // WHEN
    const result = compare && !("errors" in compare) ? heldDrawings([compare]) : [];

    // THEN
    expect(result).toEqual(["m/f.md", "m_2"]);
  });
});

describe("pageHeldDrawings", () => {
  it("lists the drawings the cells hold, of the sections among the page's drawings and of those of its chooser", () => {
    // GIVEN
    const section = sectionOf(["- p"]);
    const laid = (drawing: string) => {
      const texts = { columns: defaultColumns, rows: [{ left: [{ drawing }], right: [] }] };
      const made = section && pageCompare(section, texts, new Set(), 0, new Set([drawing]));
      if (!made || "errors" in made) throw new Error("not laid out");
      return made;
    };
    const group = { flows: [] };

    // WHEN
    const result = pageHeldDrawings({
      mainFlow: { heading: "", restHeading: "", group: { ...group, compares: [laid("m/main.md")] } },
      flows: [{ ...group, compares: [laid("m/f.md")] }],
      chooser: { options: [{ element: "m.e", title: "E", compare: laid("m/c.md") }] },
    });

    // THEN
    expect(result).toEqual(["m/main.md", "m/f.md", "m/c.md"]);
  });
});
