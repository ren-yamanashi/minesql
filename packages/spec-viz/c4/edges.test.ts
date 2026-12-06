import { describe, expect, it } from "vite-plus/test";
import type { Flowchart } from "../extract/types.ts";
import { relations } from "./edges.ts";
import type { C4Relation } from "./types.ts";

const fqnOf = (id: string) => `s.${id}`;

describe("relations", () => {
  it("矢印ごとに、ラベルの改行を空白にした名前の関係を作る", () => {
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

  it("判定に入る矢印と出る矢印を、出る矢印のラベルを名前にした 1 本の関係にまとめる", () => {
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

  it("同じ 2 つの要素の間の 2 本目からの関係の ID に、図の順の番号を付ける", () => {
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

  it("要素とその中の要素の間の関係があると、例外を投げる", () => {
    // GIVEN: input(Flowchart)
    const flowchart: Flowchart = { direction: "TB", vertices: [], edges: [{ from: "a", to: "a.b" }], subgraphs: [] };

    // WHEN
    // THEN
    expect(() => relations(flowchart, fqnOf, "v_x")).toThrow("one inside the other");
  });
});
