import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "../extract/coverage-sections.ts";
import { countParts, partWays, unassignedErrors, unshownSection } from "./part-coverage.ts";
import { type PageDrawings, siteDrawings } from "./section-coverage.ts";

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
  texts: new Map([["b: y", "notes"]]),
  writes: new Set(["b: y"]),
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
      support: [],
      omit: [],
      unassigned: [{ kind: "item", text: "a: x" }],
      errors: [],
    });
  });

  it("leaves the parts support names, a diagram by its id, to the table of support, and counts them in no other way", () => {
    // GIVEN
    const shown = { drawn: ["m/a.md#流れ table"], read: ["全体像"], later: ["c:"], support: ["a:", "m/a.md#流れ"] };

    // WHEN
    const result = section ? partWays(section, shown, page, "at") : undefined;

    // THEN
    expect(result).toEqual({
      shown: [
        { kind: "paragraph", text: "全体像" },
        { kind: "item", text: "b: y" },
        { kind: "table", text: "m/a.md#流れ table" },
      ],
      later: [{ kind: "item", text: "c: z" }],
      support: [
        { kind: "item", text: "a: x" },
        { kind: "diagram", text: "m/a.md#流れ", diagram: "flowchart" },
      ],
      omit: [],
      unassigned: [],
      errors: [],
    });
  });

  it("lists a part of support also in read or later, shown by a drawing drawn names or as written, or named by no words", () => {
    // GIVEN
    const shown = {
      drawn: ["m", "m/a.md#流れ table"],
      read: ["全体像"],
      later: ["c:"],
      support: ["全体像", "c:", "m/a.md#流れ table", "m/a.md#流れ", "ない"],
    };
    const written: PageDrawings = { ...page, drawn: new Map([["m/a.md#流れ", "prose"]]) };

    // WHEN
    const result = section ? partWays(section, shown, page, "at").errors : undefined;
    const prose = section ? partWays(section, { drawn: ["m/a.md#流れ"], support: ["b:"] }, written, "at") : undefined;

    // THEN
    expect(result).toEqual([
      "at support: no one part starts with ない",
      "at support: 全体像 is also in read",
      "at support: c: z is also in later",
      "at support: m/a.md#流れ table is shown by table m/a.md#流れ table",
      "at support: m/a.md#流れ is shown by view m",
    ]);
    expect(prose?.errors).toEqual(["at support: b: y is shown by prose m/a.md#流れ"]);
    expect(prose?.support).toEqual([{ kind: "item", text: "b: y" }]);
  });

  it("counts the parts omit names, a diagram by its id, as omitted, and in no other way", () => {
    // GIVEN
    const shown = { drawn: ["m/a.md#流れ table"], read: ["全体像"], later: ["c:"], omit: ["a:", "m/a.md#流れ"] };

    // WHEN
    const result = section ? partWays(section, shown, page, "at") : undefined;

    // THEN
    expect(result).toEqual({
      shown: [
        { kind: "paragraph", text: "全体像" },
        { kind: "item", text: "b: y" },
        { kind: "table", text: "m/a.md#流れ table" },
      ],
      later: [{ kind: "item", text: "c: z" }],
      support: [],
      omit: [
        { kind: "item", text: "a: x" },
        { kind: "diagram", text: "m/a.md#流れ", diagram: "flowchart" },
      ],
      unassigned: [],
      errors: [],
    });
  });

  it("lists a part of omit also in another key, shown by a drawing drawn names, as written or as a text, or named by no words", () => {
    // GIVEN
    const shown = {
      drawn: ["m", "m/a.md#流れ table"],
      read: ["全体像"],
      later: ["c:"],
      support: ["a:"],
      trim: ["c:"],
      omit: ["全体像", "a:", "c:", "b:", "m/a.md#流れ table", "m/a.md#流れ", "ない"],
      reword: { "a:": [{ words: "x" }] },
    };
    const written: PageDrawings = { ...page, drawn: new Map([["m/a.md#流れ", "prose"]]) };
    const noted: PageDrawings = { ...page, texts: new Map(), noted: new Map([["m/a.md#流れ", new Set(["b: y"])]]) };

    // WHEN
    const errors = section ? partWays(section, shown, page, "at").errors : undefined;
    const result = errors?.filter((error) => error.startsWith("at omit"));
    const prose = section ? partWays(section, { drawn: ["m/a.md#流れ"], omit: ["b:"] }, written, "at") : undefined;
    const notes = section ? partWays(section, { drawn: ["m"], omit: ["b:"] }, noted, "at") : undefined;

    // THEN
    expect(result).toEqual([
      "at omit: no one part starts with ない",
      "at omit: 全体像 is also in read",
      "at omit: a: x is also in support",
      "at omit: a: x is also in reword",
      "at omit: c: z is also in later",
      "at omit: c: z is also in trim",
      "at omit: b: y is shown by notes",
      "at omit: m/a.md#流れ table is shown by table m/a.md#流れ table",
      "at omit: m/a.md#流れ is shown by view m",
    ]);
    expect(prose?.errors).toEqual(["at omit: b: y is shown by prose m/a.md#流れ"]);
    expect(prose?.omit).toEqual([{ kind: "item", text: "b: y" }]);
    expect(notes?.errors).toEqual(["at omit: b: y is shown by notes"]);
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
      support: [],
      omit: [],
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

  it("shows a sequence diagram a model models names replaces, when a page draws the model", () => {
    // GIVEN
    const [sequence] = coverageSections(
      "## 実行\n\n```mermaid\nsequenceDiagram\n  A->>B: x\n```\n\n- a: x\n",
      "m/a.md",
    ).sections;
    const replacing: PageDrawings = {
      ...page,
      models: new Map([["m/x.md", ["m/a.md#実行"]]]),
      replaces: new Map([
        ["m/x.md", "m/a.md#実行"],
        ["m/y.md", "m/a.md#実行"],
      ]),
    };

    // WHEN
    const result = sequence ? partWays(sequence, { models: ["m/x.md"] }, replacing, "at") : undefined;
    const undrawn = sequence ? partWays(sequence, { models: ["m/y.md"] }, replacing, "at") : undefined;
    const unnamed = sequence ? partWays(sequence, {}, replacing, "at") : undefined;

    // THEN
    expect(result?.shown).toEqual([{ kind: "diagram", text: "m/a.md#実行", diagram: "sequenceDiagram" }]);
    expect(undrawn?.shown).toEqual([]);
    expect(unnamed?.shown).toEqual([]);
  });
});

describe("partWays of the parts trim names", () => {
  const [compared] = coverageSections(
    "## 節\n\n- 固定 (MySQL は可変)\n- 可変 (MySQL は固定)\n- 別 (InnoDB は違う)\n\n| a |\n| --- |\n| b |\n",
    "m/a.md",
  ).sections;
  const writing: PageDrawings = { ...page, writes: new Set(["固定", "可変", "別 (InnoDB は違う)"]) };

  it("shows a part the page takes as its text as the page writes it, and moves no part to another way", () => {
    // GIVEN
    const texts = new Map([["固定", "notes"]]);
    const shownAs = (text: string) => text.replace(" (MySQL は可変)", "");
    const written: PageDrawings = { ...page, texts, writes: new Set(texts.keys()), shownAs };

    // WHEN
    const result = compared ? partWays(compared, { trim: ["固定"] }, written, "at") : undefined;
    const unwritten = compared ? partWays(compared, { trim: ["固定"] }, { ...page, texts }, "at") : undefined;

    // THEN
    expect(result).toEqual({
      shown: [{ kind: "item", text: "固定 (MySQL は可変)" }],
      later: [],
      support: [],
      omit: [],
      unassigned: [
        { kind: "item", text: "可変 (MySQL は固定)" },
        { kind: "item", text: "別 (InnoDB は違う)" },
        { kind: "table", text: "m/a.md#節" },
      ],
      errors: [],
    });
    expect(unwritten?.shown).toEqual([]);
  });

  it("lists a part of trim also in support or later, without a parenthesis that starts with MySQL, or named by no words", () => {
    // GIVEN
    const shown = { later: ["可変"], support: ["固定"], trim: ["固定", "可変", "別", "ない", "m/a.md#節"] };

    // WHEN
    const result = compared ? partWays(compared, shown, writing, "at").errors : undefined;

    // THEN
    expect(result).toEqual([
      "at trim: no one part starts with ない",
      "at trim: no one part starts with m/a.md#節",
      "at trim: 固定 (MySQL は可変) is also in support",
      "at trim: 可変 (MySQL は固定) is also in later",
      "at trim: 別 (InnoDB は違う) has no parenthesis that starts with MySQL",
    ]);
  });
});

describe("partWays of the parts reword names", () => {
  const [compared] = coverageSections(
    "## 節\n\n- 既定は MySQL と同じ 8\n- 固定 (MySQL は可変)\n- 可変 (MySQL は固定)\n- 別 (InnoDB は違う)\n",
    "m/a.md",
  ).sections;
  const writing: PageDrawings = {
    ...page,
    writes: new Set(["既定は 8", "固定", "(MySQL は可変)", "(MySQL は固定)", "(InnoDB は違う)"]),
  };

  it("shows a part the page takes as its text as the page writes it", () => {
    // GIVEN
    const texts = new Map([["既定は 8", "notes"]]);
    const shownAs = (text: string) => text.replace(" MySQL と同じ", "");
    const written: PageDrawings = { ...page, texts, writes: new Set(texts.keys()), shownAs };
    const shown = { reword: { 既定は: [{ words: "MySQL と同じ" }] } };

    // WHEN
    const result = compared ? partWays(compared, shown, written, "at") : undefined;

    // THEN
    expect(result?.shown).toEqual([{ kind: "item", text: "既定は MySQL と同じ 8" }]);
    expect(result?.errors).toEqual([]);
  });

  it("lists a part of reword named twice, also in trim, later or support, with words it cannot reword, or named by no words", () => {
    // GIVEN
    const shown = {
      later: ["可変"],
      support: ["別"],
      trim: ["固定"],
      reword: {
        既定は: [{ words: "MySQL と同じ" }, { words: "MySQL と違う" }],
        "既定は MySQL": [{ words: "8" }],
        固定: [{ words: "固定" }],
        可変: [{ words: "可変" }],
        別: [{ words: "別" }],
        ない: [{ words: "ない" }],
      },
    };

    // WHEN
    const result = compared ? partWays(compared, shown, writing, "at").errors : undefined;

    // THEN
    expect(result).toEqual([
      "at reword: 既定は MySQL と同じ 8 has MySQL と違う 0 times, not once",
      "at reword: 既定は MySQL と同じ 8 is named twice",
      "at reword: 固定 (MySQL は可変) is also in trim",
      "at reword: 可変 (MySQL は固定) is also in later",
      "at reword: 別 (InnoDB は違う) is also in support",
      "at reword: no one part starts with ない",
    ]);
  });
});

describe("partWays of the parts trim and reword name that the page does not write as text", () => {
  const [mixed] = coverageSections(
    "## 節\n\n- 図だけ (MySQL は可変)\n- 書く (MySQL は固定)\n\n```sql\nSELECT 1 (MySQL は可)\n```\n",
    "m/a.md",
  ).sections;
  const trim = ["図だけ", "書く", "SELECT"];

  it("lists a part only the drawings show and a block that is not a paragraph, an item or a heading", () => {
    // GIVEN
    const writing: PageDrawings = { ...page, writes: new Set(["書く"]) };
    const reword = {
      図だけ: [{ words: "(MySQL は可変)" }],
      書く: [{ words: "(MySQL は固定)" }],
      SELECT: [{ words: "(MySQL は可)" }],
    };

    // WHEN
    const trimmed = mixed ? partWays(mixed, { read: ["図だけ"], trim }, writing, "at").errors : undefined;
    const reworded = mixed ? partWays(mixed, { read: ["図だけ"], reword }, writing, "at").errors : undefined;

    // THEN
    expect(trimmed).toEqual([
      "at trim: 図だけ (MySQL は可変) is not a text the page writes",
      "at trim: SELECT 1 (MySQL は可) is not a text the page writes",
    ]);
    expect(reworded).toEqual([
      "at reword: 図だけ (MySQL は可変) is not a text the page writes",
      "at reword: SELECT 1 (MySQL は可) is not a text the page writes",
    ]);
  });

  it("takes every paragraph, item and heading of the section shown as written as a text the page writes", () => {
    // GIVEN
    const written: PageDrawings = { ...page, drawn: new Map([["m/a.md#節", "prose"]]) };

    // WHEN
    const result = mixed ? partWays(mixed, { drawn: ["m/a.md#節"], trim }, written, "at").errors : undefined;

    // THEN
    expect(result).toEqual(["at trim: SELECT 1 (MySQL は可) is not a text the page writes"]);
  });
});

describe("partWays of the parts trim and reword name whose text a page writes as it is", () => {
  const [kept] = coverageSections("## 節\n\n- 固定 (MySQL は可変)\n", "m/a.md").sections;
  const trim = ["固定"];
  const reword = { 固定: [{ words: "(MySQL は可変)" }] };
  const own: PageDrawings = { ...page, writes: new Set() };

  it("lists a part another page writes as it is, as the page keeps its text in another section of its own", () => {
    // GIVEN
    const other: PageDrawings = { ...page, writes: new Set(["固定 (MySQL は可変)"]) };
    const site: PageDrawings = { ...own, ...siteDrawings([own, other]) };

    // WHEN
    const trimmed = kept ? partWays(kept, { trim }, site, "at").errors : undefined;
    const reworded = kept ? partWays(kept, { reword }, site, "at").errors : undefined;

    // THEN
    expect(trimmed).toEqual(["at trim: 固定 (MySQL は可変) is not a text the page writes"]);
    expect(reworded).toEqual(["at reword: 固定 (MySQL は可変) is not a text the page writes"]);
  });

  it("lists a part read names that the page writes as it is from another section of its own", () => {
    // GIVEN
    const writing: PageDrawings = { ...own, writes: new Set(["固定 (MySQL は可変)"]) };

    // WHEN
    const result = kept ? partWays(kept, { read: ["固定"], reword }, writing, "at").errors : undefined;

    // THEN
    expect(result).toEqual(["at reword: 固定 (MySQL は可変) is not a text the page writes"]);
  });

  it("takes a part another page, such as a child page, writes as trim and reword edit it", () => {
    // GIVEN
    const child: PageDrawings = { ...page, writes: new Set(["固定"]) };
    const site: PageDrawings = { ...own, ...siteDrawings([own, child]) };

    // WHEN
    const trimmed = kept ? partWays(kept, { trim }, site, "at").errors : undefined;
    const reworded = kept ? partWays(kept, { reword }, site, "at").errors : undefined;

    // THEN
    expect(trimmed).toEqual([]);
    expect(reworded).toEqual([]);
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
    expect(result).toMatchObject({ shown: [], support: [], omit: [], unassigned: [], errors: [] });
  });
});

describe("partWays of a section the table of support tells as a whole", () => {
  it("leaves every part of the section to the table of support, those the page shows included", () => {
    // WHEN
    const result = section ? partWays(section, { support: true }, page, "at") : undefined;

    // THEN
    expect(result?.support.map((part) => part.text)).toEqual([
      "全体像",
      "a: x",
      "b: y",
      "c: z",
      "m/a.md#流れ table",
      "m/a.md#流れ",
    ]);
    expect(result).toMatchObject({ shown: [], later: [], omit: [], unassigned: [], errors: [] });
  });
});

describe("partWays of a section the site shows on no page as a whole", () => {
  it("counts every part of the section as omitted, those the page shows included", () => {
    // WHEN
    const result = section ? partWays(section, { omit: true }, page, "at") : undefined;

    // THEN
    expect(result?.omit.map((part) => part.text)).toEqual([
      "全体像",
      "a: x",
      "b: y",
      "c: z",
      "m/a.md#流れ table",
      "m/a.md#流れ",
    ]);
    expect(result).toMatchObject({ shown: [], later: [], support: [], unassigned: [], errors: [] });
  });
});

describe("unassignedErrors", () => {
  it("gives an error for each part not assigned, with the id of a table and the first 40 characters of a text", () => {
    // GIVEN
    const ways = {
      shown: [],
      later: [],
      support: [],
      omit: [],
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
  it("adds up the parts shown, left for later, told by the table of support, omitted and not assigned of the sections", () => {
    // GIVEN
    const shown = { drawn: ["m/a.md#流れ table"], later: ["c:"], support: ["a:"], omit: ["全体像"] };
    const own = section ? partWays(section, shown, page, "at") : undefined;
    const none = section ? unshownSection(section) : undefined;

    // WHEN
    const result = countParts([own, none].flatMap((ways) => (ways ? [ways] : [])));

    // THEN
    expect(result).toEqual({ shown: 2, later: 1, support: 1, omit: 1, unassigned: 1 + 6 });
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
