import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "../extract/coverage-sections.ts";
import { countParts, partWays, unassignedErrors, unshownSection } from "./part-coverage.ts";
import type { PageDrawings } from "./section-coverage.ts";

const markdown = [
  "## 流れ",
  "",
  "全体像",
  "",
  "- a: x",
  "- b: y",
  "- c: z",
  "",
  "| 状態 | 結果 |",
  "| --- | --- |",
  "| TLS | エラー |",
  "",
  "```mermaid",
  "flowchart TD",
  "  p --> q",
  "```",
].join("\n");
const [section] = coverageSections(markdown, "m/a.md").sections;
const page: PageDrawings = {
  drawn: new Map([
    ["m", "view"],
    ["m/a.md#流れ table", "table"],
    ["m/a.md#上限", "interval"],
    ["m/a.md#ほか", "table"],
  ]),
  models: new Map(),
  references: new Set(),
  texts: new Set(["b: y"]),
};

describe("partWays", () => {
  it("shows a table drawn, a flowchart by a view, the parts read and the parts the page takes as its text, and leaves the parts named later", () => {
    // GIVEN
    const shown = { drawn: ["m", "m/a.md#流れ table"], read: ["全体像"], later: ["c:"] };

    // WHEN
    const result = section ? partWays(section, shown, page, "at") : undefined;

    // THEN
    expect(result).toEqual({
      shown: [
        { kind: "paragraph", text: "全体像" },
        { kind: "item", text: "b: y" },
        { kind: "table", text: "m/a.md#流れ table" },
        { kind: "diagram", text: "m/a.md#流れ", diagram: "flowchart" },
      ],
      later: [{ kind: "item", text: "c: z" }],
      unassigned: [{ kind: "item", text: "a: x" }],
      errors: [],
    });
  });

  it("leaves a table and a diagram named by their ids for later, and one of the parts that start alike by its place", () => {
    // GIVEN
    const [twice] = coverageSections(
      "## 流れ\n\n- 手順\n- 手順\n\n| a |\n| --- |\n| b |\n\n```mermaid\nflowchart TD\n  p --> q\n```\n",
      "m/a.md",
    ).sections;
    const shown = { drawn: ["m/a.md#流れ table"], read: ["手順 @1"], later: ["手順 @2", "m/a.md#流れ"] };

    // WHEN
    const result = twice ? partWays(twice, shown, page, "at") : undefined;

    // THEN
    expect(result).toEqual({
      shown: [
        { kind: "item", text: "手順" },
        { kind: "table", text: "m/a.md#流れ table" },
      ],
      later: [
        { kind: "item", text: "手順" },
        { kind: "diagram", text: "m/a.md#流れ", diagram: "flowchart" },
      ],
      unassigned: [],
      errors: [],
    });
  });

  it("takes the section's own id as a drawing of its items when the section has no table", () => {
    // GIVEN
    const [list] = coverageSections("## 上限\n\n- a: x\n", "m/a.md").sections;

    // WHEN
    const result = list ? partWays(list, { drawn: ["m/a.md#上限"] }, page, "at").errors : undefined;

    // THEN
    expect(result).toEqual([]);
  });

  it("does not show a table by a drawing of another kind with the same id", () => {
    // GIVEN
    const states: PageDrawings = { ...page, drawn: new Map([["m/a.md#流れ", "stateDiagram"]]) };

    // WHEN
    const result = section ? partWays(section, { drawn: ["m/a.md#流れ"] }, states, "at") : undefined;

    // THEN
    expect(result?.shown.map((part) => part.kind)).toEqual(["item"]);
    expect(result?.errors).toEqual(["at: m/a.md#流れ is not drawn from this section"]);
  });

  it("shows every part of a section shown as written, and not a section of another id", () => {
    // GIVEN
    const written: PageDrawings = { ...page, drawn: new Map([["m/a.md#流れ", "prose"]]) };
    const [other] = coverageSections("## 上限\n\n- a: x\n", "m/a.md").sections;

    // WHEN
    const result = section ? partWays(section, { drawn: ["m/a.md#流れ"] }, written, "at") : undefined;
    const elsewhere = other ? partWays(other, { drawn: ["m/a.md#流れ"] }, written, "at") : undefined;

    // THEN
    expect(result?.shown.length).toBe(6);
    expect(result?.unassigned).toEqual([]);
    expect(result?.errors).toEqual([]);
    expect(elsewhere?.shown).toEqual([]);
    expect(elsewhere?.errors).toEqual(["at: m/a.md#流れ is not drawn from this section"]);
  });

  it("lists words of read and later that name no one part, and drawings that are not of the section", () => {
    // GIVEN
    const [list] = coverageSections("## 上限\n\n- a: x\n- a: y\n", "m/a.md").sections;
    const shown = { drawn: ["m", "m/a.md#ほか"], read: ["a:"], later: ["ない"] };

    // WHEN
    const result = list ? partWays(list, shown, page, "at").errors : undefined;

    // THEN
    expect(result).toEqual([
      "at read: no one part starts with a:",
      "at later: no one part starts with ない",
      "at: m is not drawn from this section",
      "at: m/a.md#ほか is not drawn from this section",
    ]);
  });
});

describe("partWays of a section left for later as a whole", () => {
  it("leaves every part of the section for later, those the page shows included", () => {
    // WHEN
    const result = section ? partWays(section, { later: true }, page, "at") : undefined;

    // THEN
    expect(result?.later.map((part) => part.text)).toEqual([
      "全体像",
      "a: x",
      "b: y",
      "c: z",
      "m/a.md#流れ table",
      "m/a.md#流れ",
    ]);
    expect(result).toMatchObject({ shown: [], unassigned: [], errors: [] });
  });
});

describe("unassignedErrors", () => {
  it("gives an error for each part not assigned, with the id of a table and the first 40 characters of a text", () => {
    // GIVEN
    const ways = {
      shown: [],
      later: [],
      unassigned: [
        { kind: "item" as const, text: "a: x" },
        { kind: "paragraph" as const, text: "あ".repeat(45) },
        { kind: "table" as const, text: `m/a.md#${"い".repeat(45)}` },
      ],
      errors: [],
    };

    // WHEN
    const result = unassignedErrors(ways, "at");

    // THEN
    expect(result).toEqual([
      "at: the item a: x is not shown",
      `at: the paragraph ${"あ".repeat(40)} is not shown`,
      `at: the table m/a.md#${"い".repeat(45)} is not shown`,
    ]);
  });
});

describe("countParts", () => {
  it("adds up the parts shown, left for later and not assigned of the sections", () => {
    // GIVEN
    const own = section ? partWays(section, { drawn: ["m/a.md#流れ table"], later: ["c:"] }, page, "at") : undefined;
    const none = section ? unshownSection(section) : undefined;

    // WHEN
    const result = countParts([own, none].flatMap((ways) => (ways ? [ways] : [])));

    // THEN
    expect(result).toEqual({ shown: 2, later: 1, unassigned: 3 + 6 });
  });
});

describe("unshownSection", () => {
  it("leaves every part of the section not assigned", () => {
    // WHEN
    const result = section ? unshownSection(section) : undefined;

    // THEN
    expect(result?.unassigned.map((part) => part.kind)).toEqual([
      "paragraph",
      "item",
      "item",
      "item",
      "table",
      "diagram",
    ]);
    expect(result?.shown).toEqual([]);
  });
});
