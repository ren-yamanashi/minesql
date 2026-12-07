import { describe, expect, it } from "vite-plus/test";
import type { ModelDiagram } from "../extract/models.ts";
import { type JoinDrawings, pageJoins } from "./joins.ts";

const section = "m/a.md#流れ";

const joins = (lines: string[], from = [section]): ModelDiagram => ({
  id: "m/j.md",
  module: "m",
  from,
  kind: "joins",
  source: ["joins:", ...lines.map((line) => `  ${line}`)].join("\n"),
});

const drawings: JoinDrawings = {
  tables: [
    {
      id: section,
      title: "種別",
      header: ["種別", "関わるモジュール"],
      rows: [
        ["`SELECT`", "オプティマイザ、エグゼキュータ"],
        ["`USE`", "内部セッション"],
      ],
    },
    { id: `${section} 2`, title: "結果", header: ["場面"], rows: [["作った"], ["消した"]] },
  ],
  flows: [
    {
      id: "m/flow.md",
      title: "手順",
      vertices: [
        { id: "CR", label: "作る" },
        { id: "DR", label: "消す" },
      ],
    },
  ],
  trees: [{ id: "m/tree.md", title: "木", nodes: [{ id: "plus", label: "演算子" }] }],
  overview: {
    view: "index",
    elements: [
      { fqn: "server.session", title: "内部セッション" },
      { fqn: "server.session.optimizer", title: "オプティマイザ" },
      { fqn: "server.session.executor", title: "エグゼキュータ" },
    ],
  },
};

describe("pageJoins", () => {
  it("lights the boxes of a flowchart that each row of a table names, keyed by the row", () => {
    // GIVEN
    const model = joins(["from: m/a.md#流れ 2", "to: m/flow.md", "items:", "  作った: [CR]", "  消した: [DR]"]);

    // WHEN
    const result = pageJoins([model], drawings, [section], "m");

    // THEN
    expect(result).toEqual({
      joins: [
        {
          id: "m/j.md",
          from: `${section} 2`,
          to: "m/flow.md",
          target: "flowchart",
          title: "手順",
          lights: { "0": [{ key: "CR", label: "作る" }], "1": [{ key: "DR", label: "消す" }] },
        },
      ],
      errors: [],
    });
  });

  it("lights the elements of the overview the cells of a column name, by their titles", () => {
    // GIVEN
    const model = joins([`from: ${section}`, "to: overview", "by: 関わるモジュール"]);

    // WHEN
    const result = pageJoins([model], drawings, [section], "m").joins[0];

    // THEN
    expect(result?.target).toBe("overview");
    expect(result?.view).toBe("index");
    expect(result?.lights).toEqual({
      "0": [
        { key: "server.session.optimizer", label: "オプティマイザ" },
        { key: "server.session.executor", label: "エグゼキュータ" },
      ],
      "1": [{ key: "server.session", label: "内部セッション" }],
    });
  });

  it("lights the rows of a table from the nodes of a tree, named by the first words of their first cells", () => {
    // GIVEN
    const model = joins(["from: m/tree.md", `to: ${section}`, "items:", "  plus: ['`USE`']"]);

    // WHEN
    const result = pageJoins([model], drawings, [section], "m").joins[0];

    // THEN
    expect(result?.target).toBe("table");
    expect(result?.lights).toEqual({ plus: [{ key: "1", label: "`USE`" }] });
  });

  it.each([
    [
      "a section the page does not have",
      [`from: ${section}`, "to: overview", "by: 種別"],
      ["m/b.md#ない"],
      "m/b.md#ない is not a section of the page",
    ],
    [
      "from that the page does not draw",
      ["from: m/x.md", "to: overview", "by: 種別"],
      [section],
      "from: m/x.md is not a table or a tree",
    ],
    [
      "from that is a flowchart",
      ["from: m/flow.md", `to: ${section}`, "by: 種別"],
      [section],
      "from: m/flow.md is not a table or a tree",
    ],
    [
      "to that the page does not draw",
      [`from: ${section}`, "to: m/x.md", "by: 種別"],
      [section],
      "to: m/x.md is not a drawing",
    ],
    [
      "the overview lit from a tree",
      ["from: m/tree.md", "to: overview", "items:", "  plus: [ACL]"],
      [section],
      "to: the overview is drawn with a table",
    ],
    [
      "a column the table does not have",
      [`from: ${section}`, "to: overview", "by: 結果"],
      [section],
      "by: m/a.md#流れ has no column 結果",
    ],
    [
      "a cell naming no element",
      [`from: ${section}`, "to: m/flow.md", "by: 関わるモジュール"],
      [section],
      "to: オプティマイザ names 0 items of 手順",
    ],
    [
      "a name of no row",
      ["from: m/a.md#流れ 2", "to: m/flow.md", "items:", "  作り直した: [CR]"],
      [section],
      "from: 作り直した names 0 items of 結果",
    ],
    [
      "a name of no box",
      ["from: m/a.md#流れ 2", "to: m/flow.md", "items:", "  作った: [XX]"],
      [section],
      "to: XX names 0 items of 手順",
    ],
  ])("lists %s", (_, lines, from, expected) => {
    // GIVEN
    const model = joins(lines, from);

    // WHEN
    const result = pageJoins([model], drawings, [section], "m");

    // THEN
    expect(result.joins).toEqual([]);
    expect(result.errors).toEqual(expect.arrayContaining([expect.stringContaining(expected)]));
  });

  it("names two rows that start with the same words as no one row", () => {
    // GIVEN
    const table = { id: "t", title: "", header: ["a"], rows: [["作った"], ["作った後"]] };
    const model = joins(["from: t", "to: m/flow.md", "items:", "  作った: [CR]"]);

    // WHEN
    const result = pageJoins([model], { ...drawings, tables: [table] }, [section], "m").errors;

    // THEN
    expect(result).toEqual(["m joins m/j.md: from: 作った names 2 items of it"]);
  });
});
