import { describe, expect, it } from "vite-plus/test";
import type { Flowchart } from "../extract/types.ts";
import { relations } from "./edges.ts";
import type { C4Relation } from "./types.ts";

const fqnOf = (id: string) => `s.${id}`;

describe("relations", () => {
  it("makes a relation for each arrow, named by its label with line breaks turned into spaces", () => {
    // GIVEN: input(Flowchart)
    const flowchart: Flowchart = {
      direction: "TB",
      vertices: [],
      edges: [
        { from: "a", to: "b", label: "読む<br>書く" },
        { from: "b", to: "a" },
      ],
      subgraphs: [],
    };

    // GIVEN: output(C4Relation[])
    const expected: C4Relation[] = [
      { id: "s.a -> s.b", source: "s.a", target: "s.b", title: "読む 書く", tag: "v_x" },
      { id: "s.b -> s.a", source: "s.b", target: "s.a", tag: "v_x" },
    ];

    // WHEN
    const result = relations(flowchart, fqnOf, "v_x");

    // THEN
    expect(result).toEqual(expected);
  });

  it("joins the arrows into and out of a decision into one relation named by the outgoing arrow's label", () => {
    // GIVEN: input(Flowchart)
    const flowchart: Flowchart = {
      direction: "TB",
      vertices: [{ id: "d", label: "SQL コマンドが DML か", shape: "diamond" }],
      edges: [
        { from: "p", to: "d", label: "SQL コマンド" },
        { from: "d", to: "o", label: "YES" },
        { from: "d", to: "x", label: "NO (DDL)" },
      ],
      subgraphs: [],
    };

    // GIVEN: output(C4Relation[])
    const expected: C4Relation[] = [
      { id: "s.p -> s.o", source: "s.p", target: "s.o", title: "YES", tag: "overview" },
      { id: "s.p -> s.x", source: "s.p", target: "s.x", title: "NO (DDL)", tag: "overview" },
    ];

    // WHEN
    const result = relations(flowchart, fqnOf, "overview");

    // THEN
    expect(result).toEqual(expected);
  });

  it("numbers the IDs of the second and later relations between the same two elements in the diagram's order", () => {
    // GIVEN: input(Flowchart)
    const flowchart: Flowchart = {
      direction: "TB",
      vertices: [],
      edges: [
        { from: "a", to: "b", label: "プリペア" },
        { from: "b", to: "a", label: "結果" },
        { from: "a", to: "b", label: "実行" },
      ],
      subgraphs: [],
    };

    // WHEN
    const result = relations(flowchart, fqnOf, "v_x");

    // THEN
    expect(result.map((relation) => relation.id)).toEqual(["s.a -> s.b", "s.b -> s.a", "s.a -> s.b (2)"]);
  });

  it("throws when there is a relation between an element and an element inside it", () => {
    // GIVEN: input(Flowchart)
    const flowchart: Flowchart = { direction: "TB", vertices: [], edges: [{ from: "a", to: "a.b" }], subgraphs: [] };

    // WHEN
    // THEN
    expect(() => relations(flowchart, fqnOf, "v_x")).toThrow("one inside the other");
  });

  it("leaves out an arrow from an element to itself, keeping the others", () => {
    // GIVEN: input(Flowchart)
    const flowchart: Flowchart = {
      direction: "TB",
      vertices: [],
      edges: [
        { from: "a", to: "a", label: "前後を指す" },
        { from: "a", to: "b", label: "持つ" },
      ],
      subgraphs: [],
    };

    // WHEN
    const result = relations(flowchart, fqnOf, "v_x");

    // THEN
    expect(result.map((relation) => relation.id)).toEqual(["s.a -> s.b"]);
  });
});
