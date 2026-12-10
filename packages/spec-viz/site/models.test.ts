import { describe, expect, it } from "vite-plus/test";
import type { ClassTexts } from "../c4/texts-yaml-drawings.ts";
import type { C4View } from "../c4/types.ts";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import type { ModelDiagram } from "../extract/models.ts";
import type { ModuleSpec } from "../extract/types.ts";
import { diagramNotes, pageClassDiagrams, tone, withClassNotes } from "./models.ts";

const document = [
  "## 構成",
  "",
  "- サーバー: x",
  "",
  "### サーバー (Server)",
  "",
  "- 接続を受け入れるかどうかを決める",
  "  - この接続一覧は kill に使う",
  "",
  "## 流れ",
  "",
  "- 待ち時間の上限は小さい方",
].join("\n");
const spec: SpecSections = new Map([["m/a.md", coverageSections(document, "m/a.md")]]);
const view: C4View = {
  id: "m",
  title: "m",
  direction: "TB",
  tag: "v_m",
  include: [{ fqn: "s.m" }, { fqn: "s.m.s" }, { fqn: "s.m.s.c" }, { fqn: "s.o", faded: "m_o_faded" }],
};
const module = { slug: "m", sources: ["m/a.md"], flowchart: {} } as ModuleSpec;
const model: ModelDiagram & { classes: string[] } = {
  id: "m/x.md",
  module: "m",
  from: ["m/a.md#サーバー (Server)"],
  kind: "classDiagram",
  source: "classDiagram",
  classes: ["サーバー", "他"],
};
const texts: ClassTexts = {
  title: "関連",
  elements: { サーバー: "s.m.s", 他: "s.o" },
  described: { サーバー: "m/a.md#サーバー (Server)" },
  read: ["接続を受け入れる"],
};

describe("tone", () => {
  it("fills a box with children by its depth, a box without as the module, and another module's element faded", () => {
    // WHEN
    const result = ["s.m.s", "s.m.s.c", "s.o", "s.z"].map((fqn) => tone(fqn, [view]));

    // THEN
    expect(result).toEqual([
      { kind: "layer", depth: 2 },
      { kind: "accent" },
      { kind: "faded", color: "m_o_faded" },
      undefined,
    ]);
  });

  it("fills the element whose inside the view draws as the module, though it has children", () => {
    // GIVEN
    const inside: C4View = { ...view, of: "s.m.s" };

    // WHEN
    const result = ["s.m.s", "s.m"].map((fqn) => tone(fqn, [inside]));

    // THEN
    expect(result).toEqual([{ kind: "accent" }, { kind: "layer", depth: 1 }]);
  });
});

describe("pageClassDiagrams", () => {
  it("describes each class with the items of its section the drawings do not show, below the module's first diagram", () => {
    // WHEN
    const result = pageClassDiagrams([model], { "m/x.md": texts }, module, [view], spec);

    // THEN
    expect(result).toEqual([
      {
        id: "m/x.md",
        title: "関連",
        source: "classDiagram",
        after: "m",
        classes: [
          { name: "サーバー", tone: { kind: "layer", depth: 2 }, description: ["この接続一覧は kill に使う"] },
          { name: "他", tone: { kind: "faded", color: "m_o_faded" }, description: [] },
        ],
      },
    ]);
  });

  it("throws listing a class without an element, an element not drawn, a described section not drawn from, and words of no item", () => {
    // GIVEN
    const wrong: ClassTexts = {
      title: "関連",
      elements: { サーバー: "s.z" },
      described: { サーバー: "m/a.md#流れ" },
      read: ["ない"],
    };

    // WHEN
    // THEN
    expect(() => pageClassDiagrams([model], { "m/x.md": wrong }, module, [view], spec)).toThrow(
      [
        "m classes m/x.md: elements: no element for 他",
        "m classes m/x.md: elements: s.z is not drawn on the page",
        "m classes m/x.md: described: m/a.md#流れ is not a section the diagram is drawn from",
        "m classes m/x.md: read: no one item starts with ない",
      ].join("\n"),
    );
  });

  it("draws a diagram whose first section is in a further document below the diagram of that document's parts", () => {
    // GIVEN
    const further = { ...module, moreFlowcharts: [{ document: "m/b.md" }] } as ModuleSpec;
    const second = { ...model, from: ["m/b.md#構成"], classes: ["サーバー"] };
    const own: ClassTexts = { title: "関連", elements: { サーバー: "s.m.s" }, described: {}, read: [] };
    const views = [view, { ...view, id: "m_2", tag: "v_m_2" }];

    // WHEN
    const result = pageClassDiagrams([second], { "m/x.md": own }, further, views, spec);

    // THEN
    expect(result.map((diagram) => diagram.after)).toEqual(["m_2"]);
    expect(() => pageClassDiagrams([second], { "m/x.md": own }, module, views, spec)).toThrow(
      "m classes m/x.md: the document of m/b.md#構成 has no diagram of its parts",
    );
  });

  it("draws a diagram below the page's first view when the page does not draw the diagram of its document's parts", () => {
    // GIVEN
    const element: C4View = { ...view, id: "m_server", of: "s.m.s", page: "m/server", tag: "v_m_server" };
    const own: ClassTexts = { title: "関連", elements: { サーバー: "s.m.s", 他: "s.o" }, described: {}, read: [] };

    // WHEN
    const result = pageClassDiagrams([model], { "m/x.md": own }, module, [element], spec);

    // THEN
    expect(result.map((diagram) => diagram.after)).toEqual(["m_server"]);
  });

  it("throws for a class diagram without texts and texts without a class diagram", () => {
    // WHEN
    // THEN
    expect(() => pageClassDiagrams([model], { "m/y.md": texts }, module, [view], spec)).toThrow(
      "m classes: m/y.md is not a class diagram of models/ the page draws\nm classes: no texts for m/x.md",
    );
  });

  it("draws a class diagram at the top of a page without a diagram of the parts, each class in the page's color", () => {
    // GIVEN
    const elements = new Set(["s.m.s", "s.o"]);

    // WHEN
    const result = pageClassDiagrams([model], { "m/x.md": texts }, module, [], spec, "m/fields", elements);

    // THEN
    expect(result.map(({ after, classes }) => [after, classes.map((own) => own.tone)])).toEqual([
      ["m/fields", [{ kind: "accent" }, { kind: "accent" }]],
    ]);
  });

  it("throws for an element of no element of the model on a page without a diagram of the parts", () => {
    // GIVEN
    const wrong: ClassTexts = { ...texts, elements: { サーバー: "s.z", 他: "s.o" } };

    // WHEN
    // THEN
    expect(() =>
      pageClassDiagrams([model], { "m/x.md": wrong }, module, [], spec, "m/fields", new Set(["s.m.s", "s.o"])),
    ).toThrow("m classes m/x.md: elements: s.z is not an element of the model");
  });
});

describe("withClassNotes", () => {
  it("puts the notes of each class diagram below it and leaves the notes of the other drawings", () => {
    // GIVEN
    const classes = pageClassDiagrams([model], { "m/x.md": texts }, module, [view], spec);
    const own = [{ text: "接続を受け入れるかどうかを決める", children: [] }];
    const other = [{ text: "待ち時間の上限は小さい方", children: [] }];

    // WHEN
    const result = withClassNotes(classes, { "m/x.md": own, "m/s.md": other });

    // THEN
    expect(result).toEqual({ classes: [{ ...classes[0], notes: own }], notes: { "m/s.md": other } });
  });

  it("leaves as it is a class diagram without notes", () => {
    // GIVEN
    const classes = pageClassDiagrams([model], { "m/x.md": texts }, module, [view], spec);

    // WHEN
    const result = withClassNotes(classes, {});

    // THEN
    expect(result).toEqual({ classes, notes: {} });
  });
});

describe("diagramNotes", () => {
  it("takes the items of the sections a model or a diagram of the specification is drawn from", () => {
    // GIVEN
    const sequence: ModelDiagram = { ...model, id: "m/s.md", kind: "sequenceDiagram", from: ["m/a.md#流れ"] };

    // WHEN
    const result = diagramNotes(
      { "m/s.md": ["待ち時間"], "m/a.md#サーバー (Server)": ["この接続"] },
      [sequence],
      spec,
      "m",
    );

    // THEN
    expect(result).toEqual({
      "m/s.md": [{ text: "待ち時間の上限は小さい方", children: [] }],
      "m/a.md#サーバー (Server)": [{ text: "この接続一覧は kill に使う", children: [] }],
    });
  });

  it("takes the items of the sections a class diagram is drawn from, as for the other drawings", () => {
    // WHEN
    const result = diagramNotes({ "m/x.md": ["接続を受け入れる"] }, [model], spec, "m");

    // THEN
    expect(result).toEqual({ "m/x.md": [{ text: "接続を受け入れるかどうかを決める", children: [] }] });
  });

  it("takes the items of the sections given for a drawing drawn from none of its own (a byte table of another page)", () => {
    // WHEN
    const result = diagramNotes({ "x/b.md#1": ["待ち時間"] }, [], spec, "m", { "x/b.md#1": ["m/a.md#流れ"] });

    // THEN
    expect(result).toEqual({ "x/b.md#1": [{ text: "待ち時間の上限は小さい方", children: [] }] });
  });

  it("puts a nested item below the item it is nested in when both are shown", () => {
    // WHEN
    const result = diagramNotes({ "m/a.md#サーバー (Server)": ["接続を受け入れる", "この接続"] }, [], spec, "m");

    // THEN
    expect(result).toEqual({
      "m/a.md#サーバー (Server)": [
        {
          text: "接続を受け入れるかどうかを決める",
          children: [{ text: "この接続一覧は kill に使う", children: [] }],
        },
      ],
    });
  });

  it("takes a #### heading of the section by its first words, at the place the words list it", () => {
    // GIVEN
    const headed: SpecSections = new Map([
      ["m/h.md", coverageSections("## 値\n\n- 値は 1 つ\n\n#### 例\n\n- 仮定\n  - 表がある", "m/h.md")],
    ]);

    // WHEN
    const result = diagramNotes({ "m/h.md#値": ["値は", "例", "仮定", "表が"] }, [], headed, "m");

    // THEN
    expect(result).toEqual({
      "m/h.md#値": [
        { text: "値は 1 つ", children: [] },
        { text: "例", children: [], heading: true },
        { text: "仮定", children: [{ text: "表がある", children: [] }] },
      ],
    });
  });

  it("throws for a diagram drawn from no section and for words of no item", () => {
    // WHEN
    // THEN
    expect(() => diagramNotes({ "m/z.md": ["x"], "m/a.md#流れ": ["ない"] }, [], spec, "m")).toThrow(
      [
        "m notes: m/z.md is drawn from no section",
        "m notes m/z.md: no one item starts with x",
        "m notes m/a.md#流れ: no one item starts with ない",
      ].join("\n"),
    );
  });

  it("takes the items of other sections of the document of a diagram of the specification that notesFrom names", () => {
    // WHEN
    const result = diagramNotes(
      { "m/a.md#流れ": ["接続を受け入れる", "待ち時間"] },
      [],
      spec,
      "m",
      {},
      {
        "m/a.md#流れ": ["m/a.md#サーバー (Server)"],
      },
    );

    // THEN
    expect(result).toEqual({
      "m/a.md#流れ": [
        { text: "接続を受け入れるかどうかを決める", children: [] },
        { text: "待ち時間の上限は小さい方", children: [] },
      ],
    });
  });

  it("takes the items of a section of another document that notesFrom names", () => {
    // GIVEN
    const other: SpecSections = new Map([
      ...spec,
      ["x/b.md", coverageSections("## 解析\n\n- 毎回、解析する", "x/b.md")],
    ]);

    // WHEN
    const result = diagramNotes({ "m/a.md#流れ": ["毎回"] }, [], other, "m", {}, { "m/a.md#流れ": ["x/b.md#解析"] });

    // THEN
    expect(result).toEqual({ "m/a.md#流れ": [{ text: "毎回、解析する", children: [] }] });
  });

  it("takes the items of the sections a model is drawn from and of the other sections notesFrom names for it", () => {
    // GIVEN
    const sequence: ModelDiagram = { ...model, id: "m/s.md", kind: "sequenceDiagram", from: ["m/a.md#流れ"] };

    // WHEN
    const result = diagramNotes(
      { "m/s.md": ["待ち時間", "接続を受け入れる"] },
      [sequence],
      spec,
      "m",
      {},
      { "m/s.md": ["m/a.md#サーバー (Server)"] },
    );

    // THEN
    expect(result).toEqual({
      "m/s.md": [
        { text: "待ち時間の上限は小さい方", children: [] },
        { text: "接続を受け入れるかどうかを決める", children: [] },
      ],
    });
  });

  it("throws when notesFrom names a diagram without notes or a section the specification does not have", () => {
    // GIVEN
    const sequence: ModelDiagram = { ...model, id: "m/s.md", kind: "sequenceDiagram", from: ["m/a.md#流れ"] };
    const notes = { "m/s.md": ["待ち時間"], "m/a.md#流れ": ["待ち時間"] };
    const notesFrom = {
      "m/s.md": ["x/b.md#構成"],
      "m/a.md#流れ": ["x/b.md#流れ"],
      "m/a.md#構成": ["m/a.md#流れ"],
    };

    // WHEN
    const result = () => diagramNotes(notes, [sequence], spec, "m", {}, notesFrom);

    // THEN
    expect(result).toThrow(
      [
        "m notesFrom: m/a.md#構成 has no notes",
        "m notesFrom m/s.md: x/b.md#構成 is not a section of the specification",
        "m notesFrom m/a.md#流れ: x/b.md#流れ is not a section of the specification",
      ].join("\n"),
    );
  });

  it("takes the items of the sections of a model's unshownFrom, given apart from the specification", () => {
    // GIVEN
    const unshown: SpecSections = new Map([
      ["m/reference/r.md", coverageSections("## 埋め込み\n\n- NULL は埋め込めない", "m/reference/r.md")],
    ]);
    const tree: ModelDiagram = {
      ...model,
      id: "m/t.md",
      kind: "tree",
      from: ["m/a.md#流れ"],
      unshownFrom: ["m/reference/r.md#埋め込み"],
    };

    // WHEN
    const result = diagramNotes({ "m/t.md": ["NULL は", "待ち時間"] }, [tree], spec, "m", {}, {}, unshown);

    // THEN
    expect(result).toEqual({
      "m/t.md": [
        { text: "NULL は埋め込めない", children: [] },
        { text: "待ち時間の上限は小さい方", children: [] },
      ],
    });
  });

  it("throws when notesFrom names a section of the sections given apart from the specification", () => {
    // GIVEN
    const unshown: SpecSections = new Map([
      ["m/reference/r.md", coverageSections("## 埋め込み\n\n- NULL は埋め込めない", "m/reference/r.md")],
    ]);
    const notesFrom = { "m/a.md#流れ": ["m/reference/r.md#埋め込み"] };

    // WHEN
    const result = () => diagramNotes({ "m/a.md#流れ": ["NULL は"] }, [], spec, "m", {}, notesFrom, unshown);

    // THEN
    expect(result).toThrow(
      [
        "m notesFrom m/a.md#流れ: m/reference/r.md#埋め込み is not a section of the specification",
        "m notes m/a.md#流れ: no one item starts with NULL は",
      ].join("\n"),
    );
  });
});
