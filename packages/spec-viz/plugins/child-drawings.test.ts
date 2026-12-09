import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "../c4/texts.ts";
import type { ModelDiagram } from "../extract/models.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { ChildPage } from "../site/children.ts";
import { emptyTablesErrors, takenDrawings, takenErrors, withTakenDrawings } from "./child-drawings.ts";
import { pageScopes } from "./page-scopes.ts";
import type { SectionIndex } from "./section-index.ts";

const module = { slug: "conn", entry: { dir: "002_conn" } } as ModuleSpec;
const frame = "002_conn/a.md#フレーム";
const flags = "002_conn/a.md#フラグ";
const index: SectionIndex = {
  headings: (document) =>
    document === "002_conn/a.md"
      ? [
          { id: frame, depth: 2, line: 3 },
          { id: flags, depth: 2, line: 9 },
        ]
      : [],
  tableSection: () => frame,
  hasTable: (table) => table === "002_conn/a.md#1",
  holdsTable: (section) => section === frame,
  sectionAt: () => frame,
};
const models: ModelDiagram[] = [
  { id: "conn/flags.md", module: "conn", from: [flags, frame], kind: "flowchart", source: "" },
];
const placeAt = (model: string, section: string) => ({
  model,
  module: "conn",
  section,
  byteTable: false,
  tableSections: [],
});
const flagsPlace = placeAt("conn/flags.md", flags);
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
const columns = ["MySQL", "MineSQL"] as [string, string];
const formula = { title: "式", item: "a", names: ["b", "c"] as [string, string] };
const page = (own: Partial<PageTexts> = {}): PageTexts => ({ elements: {}, relations: {}, ...own });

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
            { id: "conn/flags.md", section: flags, place: flagsPlace },
            { id: "007_acl/acl.md#1", section: frame },
            { id: `${frame} 2`, section: frame },
            { id: `${flags} table`, section: flags },
            { id: flags, section: flags },
          ],
        ],
      ]),
      errors: [],
    });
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
            { id: `${flags} formulas`, section: flags },
            { id: `${flags} compare`, section: flags },
            { id: `${frame} 2 sequences`, section: frame },
            { id: `${flags} table choices`, section: flags },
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
});

describe("takenErrors", () => {
  it("lists a drawing the page above does not draw from, one two pages take, and one the texts of the page above name", () => {
    // GIVEN
    const sections = { ...sectionsPage, sections: [flags] };
    const children = [sections, { ...bytes, parent: "conn/flags", id: "conn/flags/bytes", tables: [flags] }];
    const taken = new Map([
      ["conn/flags", [{ id: "conn/x.md", section: frame, place: placeAt("conn/x.md", frame) }]],
      [
        "conn/flags/bytes",
        [
          { id: "conn/x.md", section: flags, place: placeAt("conn/x.md", flags) },
          { id: frame, section: frame },
        ],
      ],
    ]);
    const compare = { [frame]: { columns } };
    const texts = { conn: page(), "conn/flags": page({ compare }), "conn/flags/bytes": page({ compare }) };

    // WHEN
    const result = takenErrors(children, taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([
      "conn/flags/bytes drawings: conn/x.md is taken by another page",
      `conn/flags/bytes drawings: ${frame} is not a drawing of the page above`,
      `conn/flags: the texts name ${frame}, which the page below conn/flags/bytes draws`,
    ]);
  });

  it("lists a drawing the texts of the page taking it do not name: a number of no drawing, a section or a kind", () => {
    // GIVEN
    const children = [sectionsPage];
    const ids = [`${frame} 2`, frame, flags, `${flags} formulas`];
    const taken = new Map([["conn/flags", ids.map((id) => ({ id, section: id.startsWith(frame) ? frame : flags }))]]);
    const texts = { conn: page(), "conn/flags": page({ compare: { [flags]: { columns } } }) };

    // WHEN
    const result = takenErrors(children, taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([
      `conn/flags drawings: the page's texts name no drawing ${frame} 2`,
      `conn/flags drawings: the page's texts name no drawing ${frame}`,
      `conn/flags drawings: the page's texts name no drawing ${flags} formulas`,
    ]);
  });

  it("lists a model the page above does not draw, and a drawing the page above takes from the page above it", () => {
    // GIVEN
    const children = [sectionsPage, { ...sectionsPage, parent: "conn/flags", id: "conn/flags/bytes" }];
    const taken = new Map([
      ["conn/flags", [{ id: `${frame} formulas`, section: frame }]],
      [
        "conn/flags/bytes",
        [
          { id: "conn/flags.md", section: flags, place: flagsPlace },
          { id: `${frame} compare`, section: frame },
        ],
      ],
    ]);
    const texts = {
      conn: page({ flows: { "conn/flags.md": "流れ" } }),
      "conn/flags": page({ formulas: { [frame]: formula } }),
      "conn/flags/bytes": page({ compare: { [frame]: { columns } } }),
    };

    // WHEN
    const result = takenErrors(children, taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([
      "conn/flags/bytes drawings: conn/flags.md is not a drawing of the page above",
      `conn/flags/bytes drawings: ${frame} compare is not a drawing of the page above`,
    ]);
  });

  it("takes a drawing named with its kind while the texts of the page above name another drawing of the id", () => {
    // GIVEN
    const children = [sectionsPage];
    const taken = new Map([["conn/flags", [{ id: `${flags} formulas`, section: flags }]]]);
    const texts = {
      conn: page({ sequences: { [flags]: "流れ" }, compare: { [flags]: { columns } } }),
      "conn/flags": page({ formulas: { [flags]: formula } }),
    };

    // WHEN
    const result = takenErrors(children, taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([]);
  });
});

describe("withTakenDrawings", () => {
  it("moves the drawings a child page takes from the page above to it, which draws from their sections and reads their documents", () => {
    // GIVEN
    const children = [{ ...bytes, drawings: ["conn/flags.md", flags] }];
    const taken = new Map([
      [
        "conn/bytes",
        [
          { id: "conn/flags.md", section: flags },
          { id: flags, section: flags },
        ],
      ],
    ]);

    // WHEN
    const result = withTakenDrawings(pageScopes([module], children), children, taken).map((scope) => [
      scope.id,
      scope.drawsModel(flagsPlace),
      scope.draws(flags, flags),
      scope.drawsFrom(flags),
      scope.shows("002_conn/a.md"),
      scope.children,
    ]);

    // THEN
    expect(result).toEqual([
      ["conn", false, false, true, true, ["002_conn/a.md"]],
      ["conn/bytes", true, true, true, true, ["002_conn/a.md"]],
    ]);
  });

  it("moves the diagram of the kind named after its id, and leaves the other diagrams of the id on the page above", () => {
    // GIVEN
    const children = [{ ...bytes, drawings: [`${flags} sequences`] }];
    const taken = new Map([["conn/bytes", [{ id: `${flags} sequences`, section: flags }]]]);

    // WHEN
    const result = withTakenDrawings(pageScopes([module], children), children, taken).map((scope) => [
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
