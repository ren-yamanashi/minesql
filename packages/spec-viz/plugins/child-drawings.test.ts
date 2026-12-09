import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "../c4/texts.ts";
import type { ModelDiagram } from "../extract/models.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { ChildPage } from "../site/children.ts";
import { drawingTakers, emptyTablesErrors, takenDrawings, takenErrors, withTakenDrawings } from "./child-drawings.ts";
import { pageScopes } from "./page-scopes.ts";
import type { SectionIndex } from "./section-index.ts";

const module = { slug: "conn", entry: { dir: "002_conn" } } as ModuleSpec;
const acl = { slug: "acl", entry: { dir: "007_acl" } } as ModuleSpec;
const frame = "002_conn/a.md#フレーム";
const flags = "002_conn/a.md#フラグ";
const check = "007_acl/acl.md#照合";
const index: SectionIndex = {
  headings: (document) =>
    document === "002_conn/a.md"
      ? [
          { id: frame, depth: 2, line: 3 },
          { id: flags, depth: 2, line: 9 },
        ]
      : [],
  tableSection: () => frame,
  tableLine: () => 0,
  hasTable: (table) => table === "002_conn/a.md#1",
  holdsTable: (section) => section === frame,
  sectionAt: () => frame,
};
const models: ModelDiagram[] = [
  { id: "conn/flags.md", module: "conn", from: [flags, frame], kind: "flowchart", source: "" },
  { id: "acl/check.md", module: "acl", from: [check, flags], kind: "flowchart", source: "" },
];
const placeAt = (model: string, section: string, of = "conn") => ({
  model,
  module: of,
  section,
  byteTable: false,
  tableSections: [],
});
const flagsPlace = placeAt("conn/flags.md", flags);
const a = ["002_conn/a.md"];
const bytes: ChildPage = {
  module: "conn",
  id: "conn/bytes",
  path: "/conn/bytes",
  parent: "conn",
  tables: [frame],
  title: "並び",
  after: "a",
  reference: false,
};
const sectionsPage: ChildPage = { ...bytes, id: "conn/flags", path: "/conn/flags", tables: undefined, sections: [] };
const drawingsPage: ChildPage = { ...bytes, id: "conn/drawn", path: "/conn/drawn", tables: undefined };
const columns = ["MySQL", "MineSQL"] as [string, string];
const formula = { title: "式", item: "a", names: ["b", "c"] as [string, string] };
const page = (own: Partial<PageTexts> = {}): PageTexts => ({ elements: {}, relations: {}, ...own });

describe("drawingTakers", () => {
  it("takes the child pages and the pages whose own texts name drawings, and lists a child page whose own texts do", () => {
    // GIVEN
    const child = { ...drawingsPage, drawings: [flags] };
    const texts = { acl: page({ drawings: ["conn/flags.md"] }), "conn/drawn": page({ drawings: [frame] }) };

    // WHEN
    const result = drawingTakers([child], texts);

    // THEN
    expect(result).toEqual({
      takers: [child, { id: "acl", drawings: ["conn/flags.md"] }],
      errors: ["conn/drawn drawings: a child page's drawings are named in children of the page above"],
    });
  });
});

describe("takenDrawings", () => {
  it("places a model at its first section, a byte table the bands place in a section there, and a drawing the texts key in its section", () => {
    // GIVEN
    const child = { ...bytes, drawings: ["conn/flags.md", "007_acl/acl.md#1", `${frame} 2`, `${flags} table`, flags] };
    const texts = { "conn/bytes": page({ bands: { "007_acl/acl.md#1": { in: frame, at: "欄は" } } }) };

    // WHEN
    const result = takenDrawings([child], models, index, texts);

    // THEN
    expect(result).toEqual({
      taken: new Map([
        [
          "conn/bytes",
          [
            { id: "conn/flags.md", section: flags, place: flagsPlace, from: [flags, frame] },
            { id: "007_acl/acl.md#1", section: frame, from: [frame] },
            { id: `${frame} 2`, section: frame, from: [frame] },
            { id: `${flags} table`, section: flags, from: [flags] },
            { id: flags, section: flags, from: [flags] },
          ],
        ],
      ]),
      errors: [],
    });
  });

  it("draws a model from every section of its from, for a page no children make", () => {
    // GIVEN
    const taker = { id: "conn", drawings: ["acl/check.md"] };

    // WHEN
    const result = takenDrawings([taker], models, index, {});

    // THEN
    expect(result.taken.get("conn")).toEqual([
      { id: "acl/check.md", section: check, place: placeAt("acl/check.md", check, "acl"), from: [check, flags] },
    ]);
  });

  it("places a drawing named with its kind after its id in the section of the id", () => {
    // GIVEN
    const child = {
      ...bytes,
      drawings: [`${flags} formulas`, `${flags} compare`, `${frame} 2 sequences`, `${flags} table choices`],
    };

    // WHEN
    const result = takenDrawings([child], models, index, {});

    // THEN
    expect(result).toEqual({
      taken: new Map([
        [
          "conn/bytes",
          [
            { id: `${flags} formulas`, section: flags, from: [flags] },
            { id: `${flags} compare`, section: flags, from: [flags] },
            { id: `${frame} 2 sequences`, section: frame, from: [frame] },
            { id: `${flags} table choices`, section: flags, from: [flags] },
          ],
        ],
      ]),
      errors: [],
    });
  });

  it("lists a byte table of the specification and an id that names no drawing", () => {
    // GIVEN
    const child = { ...bytes, drawings: ["002_conn/a.md#1", "conn/none.md", "002_conn/a.md#無い", `${flags} 色`] };

    // WHEN
    const result = takenDrawings([child], models, index, {});

    // THEN
    expect(result).toEqual({
      taken: new Map(),
      errors: [
        "conn/bytes drawings: 002_conn/a.md#1 is a byte table, which tables moves with its section",
        "conn/bytes drawings: conn/none.md is neither a model of models/ nor a drawing of the specification",
        "conn/bytes drawings: 002_conn/a.md#無い is neither a model of models/ nor a drawing of the specification",
        `conn/bytes drawings: ${flags} 色 is neither a model of models/ nor a drawing of the specification`,
      ],
    });
  });

  it("lists a drawing of a document the site does not show, for a child page and for a page no children make", () => {
    // GIVEN
    const unshown = "002_connection/reference/connection_handler_spec.md";
    const child = { ...bytes, drawings: [`${unshown}#接続の受付 prose`] };
    const taker = { id: "acl", drawings: [`${unshown}#接続の受付`] };

    // WHEN
    const result = takenDrawings([child, taker], models, index, {});

    // THEN
    expect(result).toEqual({
      taken: new Map(),
      errors: [
        `conn/bytes drawings: ${unshown} is a document the site does not show`,
        `acl drawings: ${unshown} is a document the site does not show`,
      ],
    });
  });
});

describe("takenErrors", () => {
  it("takes a drawing of a sibling page and a model of another module's page", () => {
    // GIVEN
    const children = [{ ...sectionsPage, sections: [flags] }, drawingsPage];
    const taken = new Map([
      ["conn/drawn", [{ id: `${flags} formulas`, section: flags, from: [flags] }]],
      ["acl", [{ id: "conn/frame.md", section: frame, place: placeAt("conn/frame.md", frame), from: [frame] }]],
    ]);
    const texts = { conn: page(), "conn/flags": page(), "conn/drawn": page({ formulas: { [flags]: formula } }) };

    // WHEN
    const result = takenErrors(taken, pageScopes([module, acl], children), texts);

    // THEN
    expect(result).toEqual([]);
  });

  it("lists a page that draws no drawings of other pages, a drawing no page draws, and one the page itself draws", () => {
    // GIVEN
    const children = [{ ...sectionsPage, sections: [flags] }];
    const elsewhere = "009_x/x.md#a";
    const taken = new Map([
      ["conn/none", [{ id: frame, section: frame, from: [frame] }]],
      [
        "conn/flags",
        [
          { id: "x/y.md", section: elsewhere, place: placeAt("x/y.md", elsewhere, "x"), from: [elsewhere] },
          { id: `${flags} formulas`, section: flags, from: [flags] },
        ],
      ],
    ]);
    const texts = { conn: page(), "conn/flags": page({ formulas: { [flags]: formula } }) };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([
      "conn/none drawings: the page draws no drawings of other pages",
      "conn/flags drawings: x/y.md is not a drawing of any page",
      `conn/flags drawings: ${flags} formulas is a drawing of the page itself`,
    ]);
  });

  it("lists a drawing two pages take, and one the texts of the page that draws it still name", () => {
    // GIVEN
    const children = [{ ...sectionsPage, sections: [flags] }, drawingsPage];
    const taken = new Map([
      ["conn/flags", [{ id: `${frame} compare`, section: frame, from: [frame] }]],
      ["conn/drawn", [{ id: `${frame} compare`, section: frame, from: [frame] }]],
    ]);
    const compare = { [frame]: { columns } };
    const texts = { conn: page({ compare }), "conn/flags": page({ compare }), "conn/drawn": page({ compare }) };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([
      `conn: the texts name ${frame} compare, which conn/flags draws`,
      `conn/drawn drawings: ${frame} compare is taken by another page`,
      `conn: the texts name ${frame} compare, which conn/drawn draws`,
    ]);
  });

  it("lists a drawing one page takes with its kind and another page without, and takes two kinds of an id on two pages", () => {
    // GIVEN
    const children = [drawingsPage, { ...drawingsPage, id: "conn/more", path: "/conn/more" }];
    const taken = new Map([
      [
        "conn/drawn",
        [
          { id: `${frame} sequences`, section: frame, from: [frame] },
          { id: `${flags} flows`, section: flags, from: [flags] },
        ],
      ],
      [
        "conn/more",
        [
          { id: frame, section: frame, from: [frame] },
          { id: `${flags} sequences`, section: flags, from: [flags] },
        ],
      ],
    ]);
    const texts = {
      conn: page(),
      "conn/drawn": page({ sequences: { [frame]: "流れ" }, flows: { [flags]: "分岐" } }),
      "conn/more": page({ sequences: { [frame]: "流れ", [flags]: "順序" } }),
    };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([`conn/more drawings: ${frame} is taken by another page`]);
  });

  it("finds the page above that draws a diagram of a page below as its main flow, and lists the main flow its texts name", () => {
    // GIVEN
    const children = [{ ...sectionsPage, sections: [flags] }, drawingsPage];
    const taken = new Map([["conn/drawn", [{ id: flags, section: flags, from: [flags] }]]]);
    const texts = {
      conn: page({ mainFlow: { id: flags, heading: "流れ", restHeading: "詳細" } }),
      "conn/flags": page(),
      "conn/drawn": page({ sequences: { [flags]: "流れ" } }),
    };
    const scopes = pageScopes([module], children, { conn: [flags] });

    // WHEN
    const result = {
      errors: takenErrors(taken, scopes, texts),
      draws: withTakenDrawings(scopes, taken).map((scope) => [scope.id, scope.draws(flags, flags)]),
    };

    // THEN
    expect(result).toEqual({
      errors: [`conn: the texts name ${flags}, which conn/drawn draws`],
      draws: [
        ["conn", false],
        ["conn/flags", false],
        ["conn/drawn", true],
      ],
    });
  });

  it("finds the page that shows the section of a drawing of a kind other than a diagram, though a page above draws the diagram of its id as its main flow", () => {
    // GIVEN
    const children = [{ ...sectionsPage, sections: [flags] }, drawingsPage];
    const taken = new Map([["conn/drawn", [{ id: `${flags} formulas`, section: flags, from: [flags] }]]]);
    const texts = {
      conn: page({ mainFlow: { id: flags, heading: "流れ", restHeading: "詳細" } }),
      "conn/flags": page({ formulas: { [flags]: formula } }),
      "conn/drawn": page({ formulas: { [flags]: formula } }),
    };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children, { conn: [flags] }), texts);

    // THEN
    expect(result).toEqual([`conn/flags: the texts name ${flags} formulas, which conn/drawn draws`]);
  });

  it("lists a drawing a part of a relation's texts draws, but not a class diagram of the relation a page of the relation takes", () => {
    // GIVEN
    const proto = { slug: "proto", entry: { dir: "001_proto" } } as ModuleSpec;
    const flow = "001_proto/a.md#流れ";
    const diagram = "001_proto/a.md#構造";
    const children = [{ ...drawingsPage, module: "proto", parent: "proto", id: "proto/fields" }];
    const held = new Set([flow, diagram]);
    const scopes = pageScopes([module, proto], children).map((scope) =>
      scope.module === proto ? { ...scope, held } : scope,
    );
    const taken = new Map([
      ["conn", [{ id: flow, section: flow, from: [flow] }]],
      ["proto/fields", [{ id: diagram, section: diagram, from: [diagram] }]],
    ]);
    const texts = { conn: page({ sequences: { [flow]: "流れ" } }) };

    // WHEN
    const result = takenErrors(taken, scopes, texts, new Map([[diagram, "proto"]]));

    // THEN
    expect(result).toEqual([`conn drawings: ${flow} is drawn by a part of a relation`]);
  });

  it("finds the page that draws a model before any page takes a drawing, not a page that takes another model of its section", () => {
    // GIVEN
    const children = [
      { ...sectionsPage, sections: [flags] },
      { ...drawingsPage, parent: "conn/flags", id: "conn/flags/drawn" },
    ];
    const taken = new Map([
      ["conn/flags", [{ id: "conn/frame.md", section: frame, place: placeAt("conn/frame.md", frame), from: [frame] }]],
      [
        "conn/flags/drawn",
        [{ id: "conn/more.md", section: frame, place: placeAt("conn/more.md", frame), from: [frame] }],
      ],
    ]);
    const texts = {
      conn: page({ flows: { "conn/more.md": "流れ" } }),
      "conn/flags": page(),
      "conn/flags/drawn": page(),
    };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual(["conn: the texts name conn/more.md, which conn/flags/drawn draws"]);
  });

  it("lists a drawing the texts of the page taking it do not name: a number of no drawing, a section or a kind", () => {
    // GIVEN
    const children = [drawingsPage];
    const ids = [`${frame} 2`, frame, flags, `${flags} formulas`];
    const taken = new Map([
      ["conn/drawn", ids.map((id) => ({ id, section: id.startsWith(frame) ? frame : flags, from: [] }))],
    ]);
    const texts = { conn: page(), "conn/drawn": page({ compare: { [flags]: { columns } } }) };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([
      `conn/drawn drawings: the page's texts name no drawing ${frame} 2`,
      `conn/drawn drawings: the page's texts name no drawing ${frame}`,
      `conn/drawn drawings: the page's texts name no drawing ${flags} formulas`,
    ]);
  });

  it("takes a class diagram of a relation the texts do not name on a page of that relation only", () => {
    // GIVEN
    const proto = { slug: "proto", entry: { dir: "001_proto" } } as ModuleSpec;
    const diagram = "001_proto/a.md#構造";
    const children = [{ ...drawingsPage, module: "proto", parent: "proto", id: "proto/fields" }];
    const taken = new Map([
      ["proto/fields", [{ id: diagram, section: diagram, from: [diagram] }]],
      ["conn/drawn", [{ id: diagram, section: diagram, from: [diagram] }]],
    ]);
    const scopes = pageScopes([module, proto], [...children, drawingsPage]);

    // WHEN
    const result = takenErrors(taken, scopes, {}, new Map([[diagram, "proto"]]));

    // THEN
    expect(result).toEqual([
      `conn/drawn drawings: the page's texts name no drawing ${diagram}`,
      `conn/drawn drawings: ${diagram} is taken by another page`,
    ]);
  });

  it("lists a section as written a page takes, named with or without its kind, and takes another drawing of its id", () => {
    // GIVEN
    const children = [drawingsPage];
    const ids = [`${flags} prose`, frame, `${flags} formulas`];
    const taken = new Map([
      ["conn/drawn", ids.map((id) => ({ id, section: id.startsWith(frame) ? frame : flags, from: [] }))],
    ]);
    const texts = { conn: page(), "conn/drawn": page({ prose: [flags, frame], formulas: { [flags]: formula } }) };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([
      `conn/drawn drawings: ${flags} prose shows the section as written, which conn shows`,
      `conn/drawn drawings: ${frame} shows the section as written, which conn shows`,
    ]);
  });

  it("takes a drawing named with its kind while the texts of the page that draws it name another drawing of the id", () => {
    // GIVEN
    const children = [drawingsPage];
    const taken = new Map([["conn/drawn", [{ id: `${flags} formulas`, section: flags, from: [flags] }]]]);
    const texts = {
      conn: page({ sequences: { [flags]: "流れ" }, compare: { [flags]: { columns } } }),
      "conn/drawn": page({ formulas: { [flags]: formula } }),
    };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([]);
  });
});

describe("withTakenDrawings", () => {
  it("moves the drawings a child page takes from the page that draws them to it, which draws from their sections and reads their documents", () => {
    // GIVEN
    const children = [{ ...bytes, drawings: ["conn/flags.md", flags] }];
    const taken = new Map([
      [
        "conn/bytes",
        [
          { id: "conn/flags.md", section: flags, place: flagsPlace, from: [flags, frame] },
          { id: flags, section: flags, from: [flags] },
        ],
      ],
    ]);

    // WHEN
    const result = withTakenDrawings(pageScopes([module], children), taken).map((scope) => [
      scope.id,
      scope.drawsModel(flagsPlace),
      scope.draws(flags, flags),
      scope.drawsFrom(flags),
      scope.shows("002_conn/a.md"),
      scope.children,
    ]);

    // THEN
    expect(result).toEqual([
      ["conn", false, false, true, true, a],
      ["conn/bytes", true, true, true, true, a],
    ]);
  });

  it("moves a model of another module's page to the page that takes it, which draws from every section of the model's from and reads their documents", () => {
    // GIVEN
    const place = placeAt("acl/check.md", check, "acl");
    const taken = new Map([["conn", [{ id: "acl/check.md", section: check, place, from: [check, frame] }]]]);

    // WHEN
    const result = withTakenDrawings(pageScopes([module, acl], []), taken).map((scope) => [
      scope.id,
      scope.drawsModel(place),
      scope.drawsFrom(check),
      scope.drawsFrom(frame),
      scope.children,
    ]);

    // THEN
    expect(result).toEqual([
      ["conn", true, true, true, ["007_acl/acl.md", ...a]],
      ["acl", false, true, false, []],
    ]);
  });

  it("moves the diagram of the kind named after its id, and leaves the other diagrams of the id on the page that draws it", () => {
    // GIVEN
    const children = [{ ...bytes, drawings: [`${flags} sequences`] }];
    const taken = new Map([["conn/bytes", [{ id: `${flags} sequences`, section: flags, from: [flags] }]]]);

    // WHEN
    const result = withTakenDrawings(pageScopes([module], children), taken).map((scope) => [
      scope.id,
      scope.draws(flags, flags, "sequences"),
      scope.draws(flags, flags, "flows"),
    ]);

    // THEN
    expect(result).toEqual([
      ["conn", false, true],
      ["conn/bytes", true, false],
    ]);
  });
});

describe("emptyTablesErrors", () => {
  it("lists a section of tables in which, with those under it, neither the specification nor models/ has a byte table", () => {
    // GIVEN
    const other: ModelDiagram = { id: "conn/bits.md", module: "conn", from: [flags], kind: "table", source: "" };
    const byteTable = { ...other, source: "| 欄 | 大きさ | 意味 |\n| --- | --- | --- |\n| a | 1 | b |" };
    const children = [bytes, { ...bytes, id: "conn/more", path: "/conn/more", tables: [flags] }];
    const texts = {
      conn: page({ children: { bytes: { tables: [frame], title: "並び" }, more: { tables: [flags], title: "続き" } } }),
    };

    // WHEN
    const result = [
      emptyTablesErrors(children, texts, [other], index),
      emptyTablesErrors(children, texts, [byteTable], index),
    ];

    // THEN
    expect(result).toEqual([[`conn/more tables: ${flags} has no byte table`], []]);
  });
});
