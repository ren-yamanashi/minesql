import { describe, expect, it } from "vite-plus/test";
import type { ModelDiagram } from "../extract/models.ts";
import type { PageFlowGroup } from "../site/flows.ts";
import { drawingSection, orderedDrawings, withOrder } from "./drawing-order.ts";
import type { SectionIndex } from "./section-index.ts";

const insert = "d.md#挿入";
const wait = "d.md#待ち";
const cursor = "d.md#カーソル";
const index: SectionIndex = {
  headings: (document) =>
    document === "d.md"
      ? [
          { id: insert, depth: 3, line: 10 },
          { id: "d.md#重複", depth: 4, line: 15 },
          { id: wait, depth: 3, line: 30 },
          { id: cursor, depth: 3, line: 50 },
        ]
      : [],
  tableSection: () => wait,
  tableLine: () => 0,
  hasTable: (table) => table === "d.md#1",
  holdsTable: () => false,
  sectionAt: () => insert,
};
const models: ModelDiagram[] = [
  { id: "m/dup.md", module: "m", from: ["d.md#重複", wait], kind: "table", source: "" },
  { id: "m/fk.md", module: "m", from: [insert], kind: "table", source: "" },
];
const sectionOf = (id: string) => drawingSection(id, models, index);
const subsections = (section: string) =>
  section === insert ? [insert, "d.md#重複"] : [wait, cursor, "d.md#重複"].includes(section) ? [section] : [];
const group = (drawings: Partial<PageFlowGroup>): PageFlowGroup => ({ flows: [], ...drawings });
const drawing = (id: string, at: number) => ({ id, at }) as never;

describe("drawingSection", () => {
  it("places a model in the first section of its from", () => {
    // WHEN
    const result = drawingSection("m/dup.md", models, index);

    // THEN
    expect(result).toBe("d.md#重複");
  });

  it("places a byte table of another page in the section its texts' bands place it in", () => {
    // WHEN
    const result = drawingSection("other.md#2", models, index, { "other.md#2": { in: insert, at: "重複" } });

    // THEN
    expect(result).toBe(insert);
  });

  it("places a byte table of the specification in the section it is in", () => {
    // WHEN
    const result = drawingSection("d.md#1", models, index);

    // THEN
    expect(result).toBe(wait);
  });

  it("places a drawing of a section, a second table of it and a table of it shown as written in the section", () => {
    // WHEN
    const result = [insert, `${wait} 2`, `${cursor} table 2`, "d.md#ない"].map((id) =>
      drawingSection(id, models, index),
    );

    // THEN
    expect(result).toEqual([insert, wait, cursor, undefined]);
  });
});

describe("orderedDrawings", () => {
  it("draws the drawings of a section in the order of its list, where the page would draw the first of them", () => {
    // GIVEN
    const groups = [
      group({
        flows: [drawing(insert, 12), drawing(wait, 30)],
        matrices: [drawing("m/dup.md", 10), drawing("m/fk.md", 10)],
      }),
    ];
    const order = { [insert]: [insert, "m/fk.md", "m/dup.md"] };

    // WHEN
    const result = orderedDrawings(groups, order, sectionOf, subsections, "page");

    // THEN
    expect(result).toEqual([
      group({
        flows: [drawing(insert, 10), drawing(wait, 30)],
        matrices: [drawing("m/dup.md", 10 + 2 / 3), drawing("m/fk.md", 10 + 1 / 3)],
      }),
    ]);
  });

  it("names a drawing by its id with the key of its texts when the id keys more than one drawing of the page", () => {
    // GIVEN
    const compare = (at: number) => ({ id: `${cursor} (compare)`, section: cursor, at }) as never;
    const groups = [group({ choices: [drawing(cursor, 55)], compares: [compare(50)] })];
    const order = { [cursor]: [`${cursor} choices`, `${cursor} compare`] };

    // WHEN
    const result = orderedDrawings(groups, order, sectionOf, subsections, "page");

    // THEN
    expect(result).toEqual([group({ choices: [drawing(cursor, 50)], compares: [compare(50.5)] })]);
  });

  it("leaves the groups as they are when the texts have no order", () => {
    // GIVEN
    const groups = [group({ flows: [drawing(insert, 12)] })];

    // WHEN
    const result = orderedDrawings(groups, undefined, sectionOf, subsections, "page");

    // THEN
    expect(result).toBe(groups);
  });

  it("throws, listing every name and every drawing of the section that does not match the page", () => {
    // GIVEN
    const groups = [
      group({ flows: [drawing(insert, 12), drawing(wait, 30)], choices: [drawing(wait, 31)] }),
      group({ matrices: [drawing("m/dup.md", 10), drawing("m/fk.md", 10)] }),
    ];
    const order = {
      "d.md#ない": [insert],
      [insert]: [insert, "m/none.md", wait, "m/fk.md", "m/fk.md"],
    };

    // WHEN
    const result = () => orderedDrawings(groups, order, sectionOf, subsections, "page");

    // THEN
    expect(result).toThrow(
      [
        "the texts do not match the page:",
        "page order d.md#ない: not a section of the specification",
        "page order d.md#挿入: m/none.md names no drawing of the page",
        "page order d.md#挿入: d.md#待ち names more than one drawing of the page",
        "page order d.md#挿入: m/fk.md is named twice",
        "page order d.md#挿入: m/dup.md is placed in the section, but the list leaves it out",
        "page order d.md#挿入: the drawings are in more than one group",
      ].join("\n"),
    );
  });

  it("throws when the list names a drawing placed in another section", () => {
    // GIVEN
    const groups = [group({ flows: [drawing(insert, 12), drawing(wait, 30)] })];

    // WHEN
    const result = () => orderedDrawings(groups, { [insert]: [insert, wait] }, sectionOf, subsections, "page");

    // THEN
    expect(result).toThrow("page order d.md#挿入: d.md#待ち is not placed in the section");
  });

  it("throws when order lists a section and a section under it", () => {
    // GIVEN
    const groups = [group({ flows: [drawing(insert, 12)], matrices: [drawing("m/dup.md", 10)] })];
    const order = { [insert]: [insert, "m/dup.md"], "d.md#重複": ["m/dup.md"] };

    // WHEN
    const result = () => orderedDrawings(groups, order, sectionOf, subsections, "page");

    // THEN
    expect(result).toThrow(
      [
        "the texts do not match the page:",
        "page order d.md#重複: a section under d.md#挿入, which order lists too",
      ].join("\n"),
    );
  });
});

describe("withOrder", () => {
  it("orders the drawings of the page's sections by the texts' order, with the sections under each", () => {
    // GIVEN
    const groups = [group({ flows: [drawing(insert, 12)], matrices: [drawing("m/dup.md", 10)] })];
    const texts = { elements: {}, relations: {}, order: { [insert]: [insert, "m/dup.md"] } };

    // WHEN
    const result = withOrder(groups, texts, models, index, "page");

    // THEN
    expect(result).toEqual([group({ flows: [drawing(insert, 10)], matrices: [drawing("m/dup.md", 10.5)] })]);
  });
});
