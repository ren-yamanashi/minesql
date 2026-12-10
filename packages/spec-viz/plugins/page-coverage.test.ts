import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "../c4/texts.ts";
import type { SectionCoverage } from "../c4/texts-yaml-coverage.ts";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import type { PageCompare } from "../site/compare.ts";
import { pageDisplays } from "../site/display-coverage.ts";
import { withDisplayTexts } from "../site/display-texts.ts";
import { shownText } from "../site/display-words.ts";
import type { SitePage } from "../site/pages.ts";
import { siteDrawings } from "../site/section-coverage.ts";
import type { PageStateDiagram } from "../site/states.ts";
import { pageCoverageErrors, pageDrawings, unownedCoverage } from "./page-coverage.ts";

const page: SitePage = {
  path: "/m",
  viewId: "m",
  title: "M",
  moreDiagrams: [{ viewId: "m_2", title: "" }],
  flows: [
    {
      flows: [],
      sequences: [{ id: "m/s.md", title: "", at: 0, participants: [], boxes: [], nodes: [] }],
      choices: [{ id: "m/a.md#切り替え", title: "", at: 0, header: [], inputs: [], rows: [], intro: "次の設定は" }],
      intervals: [
        {
          id: "m/a.md#上限",
          title: "",
          at: 0,
          stages: [],
          limits: [{ name: "接続数の上限", description: "受け付けない", spans: [] }],
        },
      ],
      links: [
        {
          id: "m/l.md",
          title: "",
          at: 0,
          rows: 1,
          items: [],
          titles: {},
          lines: [{ left: "a", right: "b", row: 0, label: "ラベル" }],
        },
      ],
      ranges: [{ id: "m/r.md", title: "", at: 0, from: ["m/a.md#区間"], axis: "値", length: 4, rows: [] }],
      timelines: [{ id: "m/w.md", title: "", at: 0, from: ["m/a.md#待ち"], participants: ["C", "S"], flows: [] }],
      trees: [
        {
          id: "m/e.md",
          title: "",
          at: 0,
          roots: [
            { id: "a", lines: ["a"], tags: [], faded: false, description: ["カラム参照は型を得る"], children: [] },
          ],
        },
      ],
      scenarios: [{ id: "m/p.md", title: "", at: 0, set: { draw: "stack", words: {} as never, scenarios: [] } }],
      syntax: [{ id: "m/g.md", title: "", at: 0, rules: [], drawn: [] }],
      notes: { "m/s.md": [{ text: "補足", children: [] }] },
    },
  ],
  layouts: [{ tables: [{ id: "m/a.md#1", title: "", fields: [] }] }],
  classes: [
    {
      id: "m/c.md",
      title: "",
      source: "",
      after: "m",
      classes: [{ name: "サーバー", tone: { kind: "accent" }, description: ["接続を受け入れる"] }],
    },
  ],
};
const model = { module: "m", kind: "sequenceDiagram" as const, source: "" };
const spec: SpecSections = new Map([["m/a.md", coverageSections("## サーバー\n\n- 接続を受け入れる\n", "m/a.md")]]);
const texts: PageTexts = {
  elements: {},
  relations: {},
  classes: { "m/c.md": { title: "", elements: {}, described: { サーバー: "m/a.md#サーバー" }, read: [] } },
};

describe("pageDrawings", () => {
  it("collects the drawings with their kinds, the models and the texts the page shows", () => {
    // WHEN
    const result = pageDrawings(
      page,
      [
        { ...model, id: "m/s.md", from: ["m/a.md#流れ"] },
        { ...model, id: "m/t.md", from: ["m/a.md#上限"] },
        { ...model, id: "m/l.md", kind: "links", from: ["m/a.md#型"] },
        { ...model, id: "m/r.md", kind: "ranges", from: ["m/a.md#区間"] },
        { ...model, id: "m/w.md", kind: "timeline", from: ["m/a.md#待ち"] },
        { ...model, id: "m/e.md", kind: "tree", from: ["m/a.md#式"] },
        { ...model, kind: "scenario" as const, id: "m/p.md", from: ["m/a.md#入れ子"] },
        { ...model, kind: "syntax" as const, id: "m/g.md", from: ["m/a.md#入口"] },
      ],
      texts,
      spec,
    );

    // THEN
    expect([...result.drawn]).toEqual([
      ["m", "view"],
      ["m_2", "view"],
      ["m/s.md", "sequenceDiagram"],
      ["m/a.md#切り替え", "table"],
      ["m/a.md#上限", "interval"],
      ["m/l.md", "links"],
      ["m/r.md", "ranges"],
      ["m/w.md", "timeline"],
      ["m/e.md", "tree"],
      ["m/p.md", "scenario"],
      ["m/g.md", "syntax"],
      ["m/a.md#1", "table"],
      ["m/c.md", "classDiagram"],
    ]);
    expect([...result.models]).toEqual([
      ["m/s.md", ["m/a.md#流れ"]],
      ["m/l.md", ["m/a.md#型"]],
      ["m/r.md", ["m/a.md#区間"]],
      ["m/w.md", ["m/a.md#待ち"]],
      ["m/e.md", ["m/a.md#式"]],
      ["m/p.md", ["m/a.md#入れ子"]],
      ["m/g.md", ["m/a.md#入口"]],
    ]);
    expect([...result.texts]).toEqual([
      ["補足", "notes"],
      ["次の設定は", "choices intro"],
      ["接続数の上限: 受け付けない", "intervals"],
      ["ラベル", "links"],
      ["カラム参照は型を得る", "trees"],
      ["接続を受け入れる", "class descriptions"],
    ]);
  });

  it("takes the items of the described sections the class diagrams show (read) as shown by the class diagram", () => {
    // GIVEN
    const spec: SpecSections = new Map([
      ["m/a.md", coverageSections("## サーバー\n\n- 接続を受け入れる\n- 図が示す\n", "m/a.md")],
    ]);
    const own: PageTexts = {
      ...texts,
      classes: { "m/c.md": { title: "", elements: {}, described: { サーバー: "m/a.md#サーバー" }, read: ["図が"] } },
    };

    // WHEN
    const result = pageDrawings(page, [], own, spec);

    // THEN
    expect(result.texts.get("接続を受け入れる")).toBe("class descriptions");
    expect(result.texts.get("図が示す")).toBe("classDiagram");
  });

  it("takes the notes below a class diagram as notes, as those below the other drawings", () => {
    // GIVEN
    const [diagram] = page.classes ?? [];
    const noted: SitePage = {
      ...page,
      classes: diagram ? [{ ...diagram, notes: [{ text: "下の補足", children: [] }] }] : [],
    };

    // WHEN
    const result = pageDrawings(noted, [], texts, spec);

    // THEN
    expect(result.texts.get("下の補足")).toBe("notes");
  });

  it("writes the items the class diagrams show as the page writes them, and keeps how it writes them", () => {
    // GIVEN
    const spec: SpecSections = new Map([["m/a.md", coverageSections("## サーバー\n\n- MySQL での仕様\n", "m/a.md")]]);
    const own: PageTexts = {
      ...texts,
      classes: { "m/c.md": { title: "", elements: {}, described: { サーバー: "m/a.md#サーバー" }, read: ["MySQL"] } },
    };
    const shownAs = (text: string) => text.replace("での", "の");

    // WHEN
    const result = pageDrawings(page, [], own, spec, shownAs);

    // THEN
    expect(result.texts.get("MySQL の仕様")).toBe("classDiagram");
    expect(result.texts.has("MySQL での仕様")).toBe(false);
    expect(result.shownAs).toBe(shownAs);
  });
});

describe("pageDrawings of the tables and the sections shown as written", () => {
  it("collects each table of a drawing of tables, a section shown as written, and the tables the diagram draws", () => {
    // GIVEN
    const table = { heading: "", header: [], rows: [] };
    const written: SitePage = {
      path: "/e",
      viewId: "e",
      title: "E",
      drawnTables: ["README.md#モジュール"],
      flows: [
        {
          flows: [],
          specTables: [
            {
              id: "e/e.md#接続",
              title: "表",
              at: 0,
              tables: [
                { ...table, id: "e/e.md#接続" },
                { ...table, id: "e/e.md#認証" },
              ],
            },
          ],
          prose: [{ id: "i.md#目的", title: "目的", at: 0, nodes: [] }],
        },
      ],
    };

    // WHEN
    const result = pageDrawings(written, []);

    // THEN
    expect([...result.drawn]).toEqual([
      ["e", "view"],
      ["e/e.md#接続", "table"],
      ["e/e.md#認証", "table"],
      ["i.md#目的", "prose"],
      ["README.md#モジュール", "table"],
    ]);
  });
});

describe("pageCoverageErrors", () => {
  it("finds an id that names two of the page's drawings, and notes of a diagram the page does not draw", () => {
    // GIVEN
    const twice: SitePage = { ...page, layouts: [{ tables: [{ id: "m/s.md", title: "", fields: [] }] }] };
    const own: PageTexts = { ...texts, notes: { "m/x.md": ["補足"] } };

    // WHEN
    const result = pageCoverageErrors(twice, own, [], spec);

    // THEN
    expect(result).toEqual(["m drawings: m/s.md names more than one drawing", "m notes: m/x.md is not drawn"]);
  });

  it("finds notes of a class diagram a cell of a section laid side by side holds, which draws no notes", () => {
    // GIVEN
    const compare: PageCompare = {
      id: "m/a.md#サーバー (compare)",
      section: "m/a.md#サーバー",
      at: 0,
      columns: ["MySQL の仕様", "MineSQL の仕様"],
      rows: [{ left: [], right: [{ kind: "drawing", id: "m/c.md" }] }],
      texts: [],
    };
    const held: SitePage = { ...page, flows: [{ flows: [], compares: [compare] }] };
    const own: PageTexts = { ...texts, notes: { "m/c.md": ["接続を受け入れる"] } };

    // WHEN
    const result = pageCoverageErrors(held, own, [], spec);

    // THEN
    expect(result).toEqual([
      "m notes: m/c.md is drawn in a cell of a section laid side by side, which does not draw its notes",
    ]);
  });
});

describe("pageCoverageErrors with the drawings of the site", () => {
  const other: SitePage = {
    path: "/m/b",
    viewId: "m_b",
    title: "B",
    flows: [{ flows: [], sequences: [{ id: "m/o.md", title: "", at: 0, participants: [], boxes: [], nodes: [] }] }],
  };
  const models = [{ ...model, id: "m/o.md", from: ["m/a.md#サーバー"] }];
  const own: PageTexts = {
    ...texts,
    notes: { "m/o.md": ["補足"] },
    coverage: { finished: [], sections: { "m/a.md#サーバー": { models: ["m/o.md"] } } },
  };

  it("counts an item as shown when another page writes it in the notes from a section of another document", () => {
    // GIVEN
    const sequence = { id: "x/b.md#流れ", title: "", at: 0, participants: [], boxes: [], nodes: [] };
    const noting: SitePage = {
      path: "/x",
      viewId: "x",
      title: "X",
      flows: [
        { flows: [], sequences: [sequence], notes: { [sequence.id]: [{ text: "接続を受け入れる", children: [] }] } },
      ],
    };
    const noted: PageTexts = { elements: {}, relations: {}, notesFrom: { [sequence.id]: ["m/a.md#サーバー"] } };
    const named: PageTexts = {
      elements: {},
      relations: {},
      coverage: { finished: ["m/a.md"], sections: { "m/a.md#サーバー": {} } },
    };
    const drawings = pageDrawings(noting, [], noted, spec);

    // WHEN
    const result = {
      alone: pageCoverageErrors(other, named, [], spec),
      site: pageCoverageErrors(other, named, [], spec, undefined, siteDrawings([drawings])),
    };

    // THEN
    expect(drawings.noted).toEqual(new Map([["m/a.md#サーバー", new Set(["接続を受け入れる"])]]));
    expect(result).toEqual({ alone: [expect.stringContaining("is not shown")], site: [] });
  });

  it("does not count an item of another section as shown when another page writes the same text in the notes", () => {
    // GIVEN
    const spec: SpecSections = new Map([
      ["m/a.md", coverageSections("## サーバー\n\n- 接続を受け入れる\n", "m/a.md")],
      ["m/b.md", coverageSections("## 別の節\n\n- 接続を受け入れる\n", "m/b.md")],
    ]);
    const sequence = { id: "x/b.md#流れ", title: "", at: 0, participants: [], boxes: [], nodes: [] };
    const noting: SitePage = {
      path: "/x",
      viewId: "x",
      title: "X",
      flows: [
        { flows: [], sequences: [sequence], notes: { [sequence.id]: [{ text: "接続を受け入れる", children: [] }] } },
      ],
    };
    const noted: PageTexts = { elements: {}, relations: {}, notesFrom: { [sequence.id]: ["m/a.md#サーバー"] } };
    const named: PageTexts = {
      elements: {},
      relations: {},
      coverage: { finished: ["m/b.md"], sections: { "m/b.md#別の節": {} } },
    };

    // WHEN
    const result = pageCoverageErrors(
      other,
      named,
      [],
      spec,
      undefined,
      siteDrawings([pageDrawings(noting, [], noted, spec)]),
    );

    // THEN
    expect(result).toEqual(["m_b coverage m/b.md#別の節: the item 接続を受け入れる is not shown"]);
  });

  it("lets the coverage name a model another page draws, but not the notes", () => {
    // GIVEN
    const site = siteDrawings([pageDrawings(page, models), pageDrawings(other, models)]);

    // WHEN
    const result = {
      alone: pageCoverageErrors(page, own, models, spec),
      site: pageCoverageErrors(page, own, models, spec, undefined, site),
    };

    // THEN
    expect(result).toEqual({
      alone: ["m notes: m/o.md is not drawn", "m coverage m/a.md#サーバー: the model m/o.md is not drawn"],
      site: ["m notes: m/o.md is not drawn"],
    });
  });
});

describe("pageDrawings and pageCoverageErrors of the drawings a page takes", () => {
  const models = [{ ...model, id: "m/o.md", from: ["m/a.md#サーバー"] }];
  const taken = { "m/o.md": ["m/a.md#サーバー"], "m/c.md": ["m/a.md#サーバー"] };
  const empty: PageTexts = { elements: {}, relations: {} };
  const named: SitePage = { path: "/m/b", viewId: "m_b", title: "B", flows: [] };
  const taker = (notes: string[], classNotes: string[] = []): SitePage => ({
    path: "/x",
    viewId: "x",
    title: "X",
    flows: [
      {
        flows: [],
        sequences: [{ id: "m/o.md", title: "", at: 0, participants: [], boxes: [], nodes: [] }],
        notes: { "m/o.md": notes.map((text) => ({ text, children: [] })) },
      },
    ],
    classes: [
      {
        id: "m/c.md",
        title: "",
        source: "",
        after: "x",
        classes: [],
        notes: classNotes.map((text) => ({ text, children: [] })),
      },
    ],
  });
  const naming = (coverage: SectionCoverage): PageTexts => ({
    ...empty,
    coverage: { finished: ["m/a.md"], sections: { "m/a.md#サーバー": coverage } },
  });

  it("counts an item the notes of a drawing taken show as shown in the section the page that names it covers", () => {
    // GIVEN
    const spec: SpecSections = new Map([
      ["m/a.md", coverageSections("## サーバー\n\n- 接続を受け入れる\n- 図に書かない\n", "m/a.md")],
    ]);
    const page = taker(["接続を受け入れる"]);
    const own = naming({ models: ["m/o.md"] });

    // WHEN
    const result = {
      without: pageCoverageErrors(named, own, models, spec, undefined, siteDrawings([pageDrawings(page, models)])),
      taken: pageCoverageErrors(
        named,
        own,
        models,
        spec,
        undefined,
        siteDrawings([pageDrawings(page, models, empty, spec, undefined, taken)]),
      ),
    };

    // THEN
    expect(result).toEqual({
      without: [
        "m_b coverage m/a.md#サーバー: the item 接続を受け入れる is not shown",
        "m_b coverage m/a.md#サーバー: the item 図に書かない is not shown",
      ],
      taken: ["m_b coverage m/a.md#サーバー: the item 図に書かない is not shown"],
    });
  });

  it("counts an item the notes below a class diagram taken show as shown", () => {
    // GIVEN
    const spec: SpecSections = new Map([["m/a.md", coverageSections("## サーバー\n\n- 接続を受け入れる\n", "m/a.md")]]);

    // WHEN
    const result = pageDrawings(taker([], ["接続を受け入れる"]), models, empty, spec, undefined, taken);

    // THEN
    expect(result.noted).toEqual(new Map([["m/a.md#サーバー", new Set(["接続を受け入れる"])]]));
  });

  it("lets the section reword an item the notes of a drawing taken show, and counts it as shown as reworded", () => {
    // GIVEN
    const spec: SpecSections = new Map([
      ["m/a.md", coverageSections("## サーバー\n\n- MineSQL も接続を受け入れる\n", "m/a.md")],
    ]);
    const own = naming({
      models: ["m/o.md"],
      reword: { "MineSQL も接続を受け入れる": [{ words: "MineSQL も", with: "MineSQL は" }] },
    });
    const displays = pageDisplays({ m_b: own.coverage }, spec);
    const shownAs = (page: string) => (text: string) => shownText(displays(page), text);
    const drawings = pageDrawings(taker(["MineSQL は接続を受け入れる"]), models, empty, spec, shownAs("x"), taken);

    // WHEN
    const result = pageCoverageErrors(named, own, models, spec, shownAs("m_b"), siteDrawings([drawings]));

    // THEN
    expect(drawings.noted).toEqual(new Map([["m/a.md#サーバー", new Set(["MineSQL は接続を受け入れる"])]]));
    expect(result).toEqual([]);
  });
});

describe("unownedCoverage", () => {
  it("lists the sections of the coverage the page may not name", () => {
    // GIVEN
    const own: PageTexts = {
      ...texts,
      coverage: { finished: [], sections: { "m/a.md#サーバー": {}, "m/a.md#接続": {} } },
    };

    // WHEN
    const result = unownedCoverage(own, (section) => section === "m/a.md#接続", "m/b");

    // THEN
    expect(result).toEqual(["m/b coverage m/a.md#サーバー: not a section the page shows"]);
  });
});

describe("pageCoverageErrors with child pages", () => {
  it("finds a child page linked to after a drawing that is not one of the page's flows", () => {
    // GIVEN
    const linked: SitePage = {
      ...page,
      childLinks: [
        { after: "m/s.md", path: "/m/a", title: "A" },
        { after: "m/z.md", path: "/m/b", title: "B" },
      ],
    };

    // WHEN
    const result = pageCoverageErrors(linked, texts, [], spec);

    // THEN
    expect(result).toEqual([
      "m children: m/z.md is not a drawing of the page's flows nor a class diagram of models/ the page draws",
    ]);
  });

  it("lets a child page be linked to after a class diagram of models/ the page draws", () => {
    // GIVEN
    const linked: SitePage = { ...page, childLinks: [{ after: "m/c.md", path: "/m/a", title: "A" }] };

    // WHEN
    const result = pageCoverageErrors(linked, texts, [], spec);

    // THEN
    expect(result).toEqual([]);
  });

  it("finds a child page linked to after a class diagram of models/ another page draws", () => {
    // GIVEN
    const linked: SitePage = { ...page, childLinks: [{ after: "m/d.md", path: "/m/a", title: "A" }] };
    const models = [{ ...model, kind: "classDiagram" as const, id: "m/d.md", from: ["m/a.md#サーバー"] }];

    // WHEN
    const result = pageCoverageErrors(linked, texts, models, spec);

    // THEN
    expect(result).toEqual([
      "m children: m/d.md is not a drawing of the page's flows nor a class diagram of models/ the page draws",
    ]);
  });

  it("finds a child page linked to after a class diagram a cell of a section laid side by side holds", () => {
    // GIVEN
    const compare: PageCompare = {
      id: "m/a.md#サーバー (compare)",
      section: "m/a.md#サーバー",
      at: 0,
      columns: ["MySQL の仕様", "MineSQL の仕様"],
      rows: [{ left: [], right: [{ kind: "drawing", id: "m/c.md" }] }],
      texts: [],
    };
    const linked: SitePage = {
      ...page,
      flows: [{ flows: [], compares: [compare] }],
      childLinks: [{ after: "m/c.md", path: "/m/a", title: "A" }],
    };

    // WHEN
    const result = pageCoverageErrors(linked, texts, [], spec);

    // THEN
    expect(result).toEqual([
      "m children: m/c.md is drawn in a cell of a section laid side by side, which does not draw the link after it",
    ]);
  });

  it("finds a child page linked to after a drawing a cell of a section laid side by side holds, which draws no link", () => {
    // GIVEN
    const sequence = { id: "m/s.md", title: "", at: 0, participants: [], boxes: [], nodes: [] };
    const compare: PageCompare = {
      id: "m/a.md#サーバー (compare)",
      section: "m/a.md#サーバー",
      at: 0,
      columns: ["MySQL の仕様", "MineSQL の仕様"],
      rows: [{ left: [{ kind: "drawing", id: "m/s.md" }], right: [] }],
      texts: [],
    };
    const linked: SitePage = {
      ...page,
      flows: [{ flows: [], sequences: [sequence], compares: [compare] }],
      childLinks: [{ after: "m/s.md", path: "/m/a", title: "A" }],
    };

    // WHEN
    const result = pageCoverageErrors(linked, texts, [], spec);

    // THEN
    expect(result).toEqual([
      "m children: m/s.md is drawn in a cell of a section laid side by side, which does not draw the link after it",
    ]);
  });
});

describe("pageDrawings and pageCoverageErrors of a page of a relation", () => {
  const section = { id: "p/x.md#型", anchor: "spec-x-型", heading: "型", blocks: [], letters: [] };
  const relation: SitePage = {
    path: "/p",
    viewId: "p",
    title: "P",
    relation: {
      ends: ["a", "b"],
      parts: { anchors: {}, details: { heading: "", sections: [section] } },
      drawn: [["p/x.md#型", "classDiagram"]],
      texts: ["型の説明"],
    },
    childLinks: [
      { after: "p/x.md#型", path: "/p/a", title: "A" },
      { after: "p/x.md#層", path: "/p/b", title: "B" },
    ],
  };

  it("collects the drawings and the texts the parts of the relation's texts show", () => {
    // WHEN
    const result = pageDrawings(relation, [], { elements: {}, relations: {} }, spec);

    // THEN
    expect([...result.drawn]).toEqual([
      ["p", "view"],
      ["p/x.md#型", "classDiagram"],
    ]);
    expect([...result.texts]).toEqual([["型の説明", "the relation's texts"]]);
  });

  it("takes the notes at the end of a section of the parts as notes, and those from another section as noted", () => {
    // GIVEN
    const notes = { [section.id]: [{ text: "接続を受け入れる", children: [] }] };
    const noting: SitePage = { ...relation, relation: { ends: ["a", "b"], parts: { anchors: {} }, notes } };
    const own: PageTexts = { elements: {}, relations: {}, notesFrom: { [section.id]: ["m/a.md#サーバー"] } };

    // WHEN
    const result = pageDrawings(noting, [], own, spec);

    // THEN
    expect(result.texts.get("接続を受け入れる")).toBe("notes");
    expect(result.noted).toEqual(new Map([["m/a.md#サーバー", new Set(["接続を受け入れる"])]]));
  });

  it("lets the notes be keyed by a section the parts show under a heading of its own, but not by a drawing of theirs", () => {
    // GIVEN
    const drawing: SitePage = {
      ...relation,
      relation: {
        ends: ["a", "b"],
        parts: { anchors: {}, details: { heading: "", sections: [section] } },
        drawn: [["p/y.md#図", "classDiagram"]],
      },
      childLinks: [],
    };
    const own: PageTexts = { ...texts, notes: { [section.id]: ["型の説明"], "p/y.md#図": ["図の説明"] } };

    // WHEN
    const result = pageCoverageErrors(drawing, own, [], spec);

    // THEN
    expect(result).toEqual([
      "p notes: p/y.md#図 is drawn as a classDiagram by the parts of the relation's texts, which draw no notes below a drawing",
    ]);
  });

  it("lets a child page be linked to after a section the parts show under a heading of its own, and nowhere else", () => {
    // WHEN
    const result = pageCoverageErrors(relation, texts, [], spec);

    // THEN
    expect(result).toEqual([
      "p children: p/x.md#層 is not a drawing of the page's flows nor a class diagram of models/ the page draws nor a section the relation's texts show under a heading",
    ]);
  });
});

describe("pageDrawings of the detail drawings", () => {
  it("collects matrices and bands as tables and formulas, and the texts of their marks, formulas and columns", () => {
    // GIVEN
    const compare = {
      id: "m/a.md#サーバー (compare)",
      section: "m/a.md#サーバー",
      at: 0,
      columns: ["前", "後"] as [string, string],
      rows: [{ left: [{ kind: "table" as const, id: "m/a.md#表", header: [], rows: [] }], right: [] }],
      texts: ["前", "a"],
    };
    const detailed: SitePage = {
      path: "/m/a",
      viewId: "m_2",
      title: "A",
      texts: "m/a",
      flows: [
        {
          flows: [],
          matrices: [
            {
              id: "m/x.md",
              title: "",
              at: 0,
              heads: [],
              groups: [],
              rows: [{ heads: [], values: [], mark: ["`A`: 使わない", "受け付ける"] }],
            },
          ],
          byteBands: [{ id: "x/c.md#1", at: 0, table: { id: "x/c.md#1", title: "", fields: [] } }],
          formulas: [
            {
              id: "m/a.md#流れ (formula)",
              title: "",
              at: 0,
              item: "`M`: 応答",
              formulas: [
                { name: "a", pieces: [] },
                { name: "b", pieces: [] },
              ],
            },
          ],
          compares: [compare],
        },
      ],
      chooser: { options: [{ element: "s", title: "S", compare: { ...compare, texts: ["後", "b"] } }] },
    };

    // WHEN
    const result = pageDrawings(detailed, [], { elements: {}, relations: {} }, spec);

    // THEN
    expect([...result.drawn]).toEqual([
      ["m_2", "view"],
      ["m/x.md", "table"],
      ["x/c.md#1", "table"],
      ["m/a.md#流れ (formula)", "formula"],
      ["m/a.md#表", "table"],
    ]);
    expect([...result.texts]).toEqual([
      ["`A`: 使わない", "matrices"],
      ["受け付ける", "matrices"],
      ["`M`: 応答", "formulas"],
      ["前", "compare"],
      ["a", "compare"],
      ["後", "compare"],
      ["b", "compare"],
    ]);
  });
});

describe("pageDrawings and pageCoverageErrors of the texts the page writes", () => {
  const markdown = [
    "## 状態",
    "",
    "- 受付済み (`accepted`): 受け付けた (MySQL は別)",
    "  - 受け付けると数える (MySQL は別)",
    "- セッションの状態 (MySQL は別)",
    "  - 確立 (`open`): 開いた",
    "- 起きること (MySQL は別)",
    "  - 届く (MySQL は別)",
    "",
    "## クラス",
    "",
    "- 図が示す (MySQL は別)",
    "- 図だけが示す (MySQL は別)",
    "",
    "## 比べ",
    "",
    "- MySQL での仕様 (MySQL は別)",
    "  - 項目 (MySQL は別)",
  ].join("\n");
  const spec: SpecSections = new Map([["m/a.md", coverageSections(markdown, "m/a.md")]]);
  const states: PageStateDiagram = {
    id: "m/a.md#状態",
    title: "",
    at: 0,
    start: "accepted",
    rows: [],
    tail: [],
    transitions: [],
    states: [
      { id: "accepted", name: "受付済み", meaning: ["受け付けた (MySQL は別)", "受け付けると数える (MySQL は別)"] },
    ],
    sideStates: { title: "セッションの状態 (MySQL は別)", states: [{ id: "open", name: "確立", meaning: ["開いた"] }] },
    events: { title: "起きること (MySQL は別)", items: ["届く (MySQL は別)"] },
  };
  const compare: PageCompare = {
    id: "m/a.md#比べ (compare)",
    section: "m/a.md#比べ",
    at: 0,
    columns: ["MySQL の仕様", "MineSQL の仕様"],
    rows: [
      {
        left: [{ kind: "items", subtitle: "MySQL は別", items: [{ text: "項目 (MySQL は別)", children: [] }] }],
        right: [],
      },
    ],
    texts: ["MySQL での仕様 (MySQL は別)", "項目 (MySQL は別)"],
  };
  const written: SitePage = {
    path: "/m",
    viewId: "m",
    title: "M",
    flows: [{ flows: [], states: [states], compares: [compare] }],
    classes: [{ id: "m/c.md", title: "", source: "", after: "m", classes: [] }],
  };
  const texts = (sections: Record<string, SectionCoverage>): PageTexts => ({
    elements: {},
    relations: {},
    classes: { "m/c.md": { title: "", elements: {}, described: { サーバー: "m/a.md#クラス" }, read: ["図が"] } },
    coverage: { finished: [], sections },
  });

  it("writes the texts it shows but the items its class diagrams read and the titles of the columns, and what its state diagrams write whole", () => {
    // WHEN
    const result = pageDrawings(written, [], texts({}), spec);

    // THEN
    expect([...result.writes]).toEqual([
      "項目 (MySQL は別)",
      "受け付けると数える (MySQL は別)",
      "セッションの状態 (MySQL は別)",
      "起きること (MySQL は別)",
      "届く (MySQL は別)",
    ]);
    expect(result.texts.get("図が示す (MySQL は別)")).toBe("classDiagram");
    expect(result.texts.get("MySQL での仕様 (MySQL は別)")).toBe("compare");
  });

  it("lists a part of trim and reword it does not write: a state's item, a part read, an item a class diagram reads, and a column's title", () => {
    // GIVEN
    const own = texts({
      "m/a.md#状態": { read: ["受付済み"], trim: ["受付済み", "受け付けると", "セッション", "起きること", "届く"] },
      "m/a.md#クラス": { read: ["図だけ"], trim: ["図が"], reword: { 図だけ: [{ words: "(MySQL は別)" }] } },
      "m/a.md#比べ": {
        reword: { "MySQL での仕様": [{ words: "(MySQL は別)" }], 項目: [{ words: "(MySQL は別)" }] },
      },
    });
    const display = pageDisplays({ m: own.coverage }, spec)("m");
    const shownAs = (text: string) => shownText(display, text);

    // WHEN
    const result = pageCoverageErrors(withDisplayTexts(written, display), own, [], spec, shownAs);

    // THEN
    expect(result).toEqual([
      "m coverage m/a.md#状態 trim: 受付済み (`accepted`): 受け付けた (MySQL は別) is not a text the page writes",
      "m coverage m/a.md#クラス trim: 図が示す (MySQL は別) is not a text the page writes",
      "m coverage m/a.md#クラス reword: 図だけが示す (MySQL は別) is not a text the page writes",
      "m coverage m/a.md#比べ reword: MySQL での仕様 (MySQL は別) is not a text the page writes",
    ]);
  });
});
