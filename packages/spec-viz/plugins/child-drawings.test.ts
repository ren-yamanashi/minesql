import { describe, expect, it } from "vite-plus/test";
import type { ModelDiagram } from "../extract/models.ts";
import { drawingTakers, emptyTablesErrors, takenDrawings, takenSources, withTakenDrawings } from "./child-drawings.ts";
import { acl, bytes, drawingsPage, flags, frame, module, page, placeAt } from "./drawings-fixture.test-helper.ts";
import { pageScopes } from "./page-scopes.ts";
import type { SectionIndex } from "./section-index.ts";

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
const flagsPlace = placeAt("conn/flags.md", flags);
const a = ["002_conn/a.md"];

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

describe("takenSources", () => {
  it("keys the sections of a drawing taken by its id without its kind, and those of a model a page of byte tables notes by its file", () => {
    // GIVEN
    const taken = new Map([
      [
        "conn/drawn",
        [
          { id: `${flags} sequences`, section: flags, from: [flags] },
          { id: `${flags} formulas`, section: flags, from: [flags] },
          { id: "acl/check.md", section: check, place: placeAt("acl/check.md", check, "acl"), from: [check, flags] },
        ],
      ],
    ]);
    const texts = { "conn/bytes": page({ notes: { "conn/flags.md": ["補足"] } }) };

    // WHEN
    const result = takenSources(taken, [bytes, drawingsPage], texts, models);

    // THEN
    expect(result).toEqual(
      new Map([
        ["conn/drawn", { [flags]: [flags], "acl/check.md": [check, flags] }],
        ["conn/bytes", { "conn/flags.md": [flags, frame] }],
      ]),
    );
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
