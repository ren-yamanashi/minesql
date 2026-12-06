import { describe, expect, it } from "vite-plus/test";
import type { Flowchart } from "../extract/types.ts";
import { branchKind, relations } from "./edges.ts";

const fqnOf = (id: string) => `s.${id}`;

describe("relations", () => {
  it("turns each edge into a relation with its label as the title, line breaks as spaces", () => {
    const flowchart: Flowchart = {
      direction: "TB",
      vertices: [],
      edges: [
        { from: "a", to: "b", label: "読む<br>書く" },
        { from: "b", to: "a" },
      ],
      subgraphs: [],
    };
    expect(relations(flowchart, fqnOf, "v_x")).toEqual([
      { source: "s.a", target: "s.b", title: "読む 書く", tag: "v_x" },
      { source: "s.b", target: "s.a", tag: "v_x" },
    ]);
  });

  it("joins the arrows into and out of a decision, titled by the branch's kind", () => {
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
    expect(relations(flowchart, fqnOf, "overview")).toEqual([
      { source: "s.p", target: "s.o", title: "DML", tag: "overview" },
      { source: "s.p", target: "s.x", title: "DDL", tag: "overview" },
    ]);
  });

  it("throws for a branch that names no kind", () => {
    expect(() => branchKind("SQL コマンドが DML か", "NO")).toThrow("names no kind");
    expect(() => branchKind("DML", "YES")).toThrow("names no kind");
  });

  it("throws for a relation between an element and its own part (LikeC4 rejects it)", () => {
    const flowchart: Flowchart = { direction: "TB", vertices: [], edges: [{ from: "a", to: "a.b" }], subgraphs: [] };
    expect(() => relations(flowchart, fqnOf, "v_x")).toThrow("one inside the other");
  });
});
