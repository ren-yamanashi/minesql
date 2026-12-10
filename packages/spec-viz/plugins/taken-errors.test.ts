import { describe, expect, it } from "vite-plus/test";
import { withTakenDrawings } from "./child-drawings.ts";
import {
  acl,
  aclBandInFlags,
  aclTable,
  bytes,
  choice,
  columns,
  drawingsPage,
  flags,
  formula,
  frame,
  module,
  page,
  placeAt,
  proto,
  sectionsPage,
} from "./drawings-fixture.test-helper.ts";
import { pageScopes } from "./page-scopes.ts";
import { takenErrors } from "./taken-errors.ts";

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

  it("lists the drawings the texts of a page name with another key in the section of a drawing the page takes with its kind: a table the reader picks a row of and the section as written", () => {
    // GIVEN
    const children = [drawingsPage];
    const taken = new Map([["conn/drawn", [{ id: `${flags} formulas`, section: flags, from: [flags] }]]]);
    const texts = {
      conn: page(),
      "conn/drawn": page({ formulas: { [flags]: formula }, choices: { [flags]: choice }, prose: [flags] }),
    };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([
      `conn/drawn choices: ${flags} is drawn by conn, which the page does not take`,
      `conn/drawn prose: ${flags} is drawn by conn, which the page does not take`,
    ]);
  });

  it("takes every drawing of a section the texts of a page name when the page takes the section without a kind", () => {
    // GIVEN
    const children = [drawingsPage];
    const taken = new Map([["conn/drawn", [{ id: flags, section: flags, from: [flags] }]]]);
    const texts = {
      conn: page(),
      "conn/drawn": page({ formulas: { [flags]: formula }, choices: { [flags]: choice } }),
    };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([]);
  });

  it("lists a byte table of another page a band of the texts of a page places in the section of a drawing the page takes with its kind", () => {
    // GIVEN
    const children = [drawingsPage];
    const taken = new Map([["conn/drawn", [{ id: `${flags} formulas`, section: flags, from: [flags] }]]]);
    const texts = {
      conn: page(),
      "conn/drawn": page({ formulas: { [flags]: formula }, bands: { [aclTable]: aclBandInFlags } }),
    };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([`conn/drawn bands: ${aclTable} is drawn by conn, which the page does not take`]);
  });

  it("takes a byte table of another page a band of the texts of a page places in the section of a drawing the page takes with its kind, when the page takes the byte table too", () => {
    // GIVEN
    const children = [drawingsPage];
    const taken = new Map([
      [
        "conn/drawn",
        [
          { id: `${flags} formulas`, section: flags, from: [flags] },
          { id: aclTable, section: flags, from: [flags] },
        ],
      ],
    ]);
    const texts = {
      conn: page(),
      "conn/drawn": page({ formulas: { [flags]: formula }, bands: { [aclTable]: aclBandInFlags } }),
    };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([]);
  });

  it("takes a drawing for a page of byte tables whose texts name another drawing of the section of its tables, which it draws from before it takes any", () => {
    // GIVEN
    const children = [bytes];
    const taken = new Map([["conn/bytes", [{ id: `${frame} formulas`, section: frame, from: [frame] }]]]);
    const texts = {
      conn: page({ compare: { [frame]: { columns } } }),
      "conn/bytes": page({ formulas: { [frame]: formula }, compare: { [frame]: { columns } } }),
    };

    // WHEN
    const result = takenErrors(taken, pageScopes([module], children), texts);

    // THEN
    expect(result).toEqual([]);
  });
});
