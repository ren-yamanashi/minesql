import { describe, expect, it } from "vite-plus/test";
import { flowLinks, matrixOf, movesOf } from "./moves";
import { model, type Flow, type Model } from "./types";

const flow = (name: string, step: Flow["steps"][string], links?: Flow["links"]): Flow => ({
  of: "e",
  name,
  steps: { a: step },
  links,
  source: { section: "s", lines: [1] },
});

const small: Model = {
  ...model,
  elements: { e: { name: "E", boundary: false } },
  responsibilities: { r: { name: "R", text: "r", links: [{ to: "flows.coarse", as: "uses" }] } },
  flows: {
    coarse: flow("coarse", {
      kind: "action",
      text: "A",
      links: [{ to: "flows.other", part: "steps.a", as: "uses" }],
    }),
    fine: flow("fine", { kind: "action", text: "A" }, [{ to: "flows.coarse", part: "steps.a", as: "refines" }]),
    other: flow("other", { kind: "action", text: "A" }),
  },
};

describe("movesOf", () => {
  it("goes from a step to the flow that refines it and to the flow it uses", () => {
    // GIVEN small, whose step coarse.a is refined by fine and uses other

    // WHEN
    const moves = movesOf(small);

    // THEN
    expect(moves).toEqual([
      { from: "coarse", step: "a", to: "fine", kind: "detail" },
      { from: "coarse", step: "a", to: "other", toStep: "a", kind: "uses" },
    ]);
  });

  it("names only flows and steps the model has", () => {
    // GIVEN
    const { flows } = model;

    // WHEN
    const moves = movesOf(model);

    // THEN
    for (const { from, step, to, toStep } of moves) {
      expect(flows[from].steps).toHaveProperty([step]);
      expect(flows).toHaveProperty([to]);
      if (toStep !== undefined) expect(flows[to].steps).toHaveProperty([toStep]);
    }
  });
});

describe("flowLinks", () => {
  it("joins the moves between the same flows and lists each step once", () => {
    // GIVEN
    const move = { from: "a", to: "b", kind: "uses" } as const;

    // WHEN
    const links = flowLinks([
      { ...move, step: "x" },
      { ...move, step: "x", toStep: "z" },
      { ...move, step: "y" },
    ]);

    // THEN
    expect(links).toEqual([{ from: "a", to: "b", kind: "uses", steps: ["x", "y"] }]);
  });
});

describe("matrixOf", () => {
  it("holds in a row the flows of a behavior and the ones they move to", () => {
    // GIVEN small, whose responsibility r names the flow coarse

    // WHEN
    const matrix = matrixOf(small);

    // THEN
    expect(matrix.focuses).toEqual(["e"]);
    expect(matrix.rows[0].cells.e).toEqual([
      { flow: "coarse", via: "own" },
      { flow: "fine", via: "detail" },
      { flow: "other", via: "uses" },
    ]);
  });

  it("shows every flow of the model in some row", () => {
    // GIVEN
    const flows = Object.keys(model.flows);

    // WHEN
    const { rows } = matrixOf(model);

    // THEN
    const shown = new Set(rows.flatMap((row) => Object.values(row.cells).flatMap((cells) => cells.map((c) => c.flow))));
    expect([...shown].sort()).toEqual(flows.sort());
  });
});
