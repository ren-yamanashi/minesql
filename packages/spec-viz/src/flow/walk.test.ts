import { describe, expect, it } from "vite-plus/test";
import type { PageFlow } from "../../site/flows.ts";
import { type Lit, litBy, nextOptions, type Option, plainText, type Step } from "./walk.ts";

type Graph = Pick<PageFlow, "vertices" | "arrows">;

// A → B → (はい) C, (いいえ) D → B; X → D from outside.
const graph: Graph = {
  vertices: [
    { id: "A", label: "受け取る" },
    { id: "B", label: "判定<br/>する" },
    { id: "C", label: "返す" },
    { id: "D", label: "やり直す" },
    { id: "X", label: "割り込み" },
  ],
  arrows: [
    { id: "L_A_B_0", from: "A", to: "B" },
    { id: "L_B_C_0", from: "B", to: "C", label: "はい" },
    { id: "L_B_D_0", from: "B", to: "D", label: "いいえ" },
    { id: "L_D_B_0", from: "D", to: "B" },
    { id: "L_X_D_0", from: "X", to: "D" },
  ],
};

describe("nextOptions", () => {
  it("offers as the first step the vertices no arrow comes to from another vertex, in the order written", () => {
    // GIVEN: input(Step[])
    const path: Step[] = [];

    // GIVEN: output(Option[])
    const expected: Option[] = [
      { step: { vertex: "A" }, label: "受け取る" },
      { step: { vertex: "X" }, label: "割り込み" },
    ];

    // WHEN
    const result = nextOptions(graph, path);

    // THEN
    expect(result).toEqual(expected);
  });

  it("starts from the first vertex when arrows come to every vertex", () => {
    // GIVEN: input(Graph)
    const loop: Graph = {
      vertices: [
        { id: "W", label: "待つ" },
        { id: "F", label: "書き出す" },
      ],
      arrows: [
        { id: "L_W_F_0", from: "W", to: "F" },
        { id: "L_F_W_0", from: "F", to: "W" },
      ],
    };

    // WHEN
    const result = nextOptions(loop, []);

    // THEN
    expect(result).toEqual([{ step: { vertex: "W" }, label: "待つ" }]);
  });

  it("counts a vertex reached only by its own loop arrow as a starting vertex", () => {
    // GIVEN: input(Graph)
    const self: Graph = {
      vertices: [
        { id: "W", label: "待つ" },
        { id: "R", label: "読む" },
      ],
      arrows: [
        { id: "L_R_R_0", from: "R", to: "R", label: "次" },
        { id: "L_R_W_0", from: "R", to: "W" },
        { id: "L_W_W_0", from: "W", to: "W" },
      ],
    };

    // WHEN
    const result = nextOptions(self, []);

    // THEN
    expect(result).toEqual([{ step: { vertex: "R" }, label: "読む" }]);
  });

  it("offers the outgoing arrows of a branch in the order written, with their labels", () => {
    // GIVEN: input(Step[])
    const path: Step[] = [{ vertex: "A" }, { vertex: "B", arrow: "L_A_B_0" }];

    // GIVEN: output(Option[])
    const expected: Option[] = [
      { step: { vertex: "C", arrow: "L_B_C_0" }, label: "はい" },
      { step: { vertex: "D", arrow: "L_B_D_0" }, label: "いいえ" },
    ];

    // WHEN
    const result = nextOptions(graph, path);

    // THEN
    expect(result).toEqual(expected);
  });

  it("labels an arrow without a label with the label of the vertex it goes to", () => {
    // GIVEN: input(Step[])
    const path: Step[] = [{ vertex: "X" }];

    // WHEN
    const result = nextOptions(graph, path);

    // THEN
    expect(result).toEqual([{ step: { vertex: "D", arrow: "L_X_D_0" }, label: "やり直す" }]);
  });

  it("offers nothing at a vertex without outgoing arrows", () => {
    // GIVEN: input(Step[])
    const path: Step[] = [{ vertex: "A" }, { vertex: "B", arrow: "L_A_B_0" }, { vertex: "C", arrow: "L_B_C_0" }];

    // WHEN
    const result = nextOptions(graph, path);

    // THEN
    expect(result).toEqual([]);
  });
});

describe("litBy", () => {
  it("makes the last step the current one, and the vertices and arrows before it passed", () => {
    // GIVEN: input(Step[])
    const path: Step[] = [
      { vertex: "A" },
      { vertex: "B", arrow: "L_A_B_0" },
      { vertex: "D", arrow: "L_B_D_0" },
      { vertex: "B", arrow: "L_D_B_0" },
    ];

    // GIVEN: output(Lit)
    const expected: Lit = {
      current: { vertex: "B", arrow: "L_D_B_0" },
      vertices: new Set(["A", "B", "D"]),
      arrows: new Set(["L_A_B_0", "L_B_D_0"]),
    };

    // WHEN
    const result = litBy(path);

    // THEN
    expect(result).toEqual(expected);
  });

  it("lights nothing before the first step", () => {
    // WHEN
    const result = litBy([]);

    // THEN
    expect(result).toEqual({ vertices: new Set(), arrows: new Set() });
  });
});

describe("plainText", () => {
  it("turns a mermaid line break and the spaces after it into one space", () => {
    // WHEN
    const result = plainText("セッションを閉じる <br /> / リセット<br>(keep_open なし)");

    // THEN
    expect(result).toBe("セッションを閉じる / リセット (keep_open なし)");
  });

  it("keeps the spaces HTML does not collapse, such as no-break spaces, as they are", () => {
    // WHEN
    const result = ["SELECT a  +  1", "SELECT a  +  1 "].map(plainText);

    // THEN
    expect(result).toEqual(["SELECT a  +  1", "SELECT a  + 1"]);
  });
});
