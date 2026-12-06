import { describe, expect, it } from "vite-plus/test";
import { entryOf, orientViews } from "./orient.ts";
import type { C4Model, C4View } from "./types.ts";

const chain = ["a", "b", "c", "d"];
const chainView = (id: string, tag: string): C4View => ({
  id,
  title: id,
  direction: "TB",
  tag,
  include: chain.map((fqn) => ({ fqn })),
});
const chainRelations = (tag: string) =>
  chain.slice(1).map((id, index) => {
    const source = chain[index] ?? "";
    return { id: `${source} -> ${id}`, source, target: id, tag };
  });

const model: C4Model = {
  colors: {},
  elements: chain.map((id) => ({ fqn: id, kind: "container", title: id })),
  relations: [...chainRelations("overview"), ...chainRelations("v_m")],
  views: [chainView("index", "overview"), chainView("m", "v_m")],
};

describe("orientViews", () => {
  it("lays out a diagram without a single entry from left to right in a wide frame", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      relations: [...model.relations, { id: "a2 -> b", source: "a2", target: "b", tag: "v_m" }],
    };

    // WHEN
    const result = await orientViews(input, 3);

    // THEN
    expect(result.views.map((view) => view.direction)).toEqual(["TB", "LR"]);
  });

  it("keeps the diagram's direction for a diagram without a single entry when that direction fits the frame better", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      relations: [...model.relations, { id: "a2 -> b", source: "a2", target: "b", tag: "v_m" }],
    };

    // WHEN
    const result = await orientViews(input, 1 / 3);

    // THEN
    expect(result.views.map((view) => view.direction)).toEqual(["TB", "TB"]);
  });

  it("lays out the overview and a diagram with a single entry from top to bottom, whatever the frame", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = { ...model, views: model.views.map((view) => ({ ...view, direction: "LR" })) };

    // WHEN
    const result = await orientViews(input, 3);

    // THEN
    expect(result.views.map((view) => view.direction)).toEqual(["TB", "TB"]);
  });

  it("changes nothing but the direction", async () => {
    // WHEN
    const result = await orientViews(model, 3);

    // THEN
    expect({ ...result, views: result.views.map((view) => ({ ...view, direction: "TB" })) }).toEqual(model);
  });
});

describe("entryOf", () => {
  it("returns the element when exactly one element starts relations of the view and ends none", () => {
    // GIVEN: input(C4View)
    const view: C4View = chainView("m", "v_m");

    // WHEN
    // THEN
    expect(entryOf(model, view)).toBe("a");
  });

  it("returns undefined when two or more such elements exist", () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      relations: [...model.relations, { id: "a2 -> b", source: "a2", target: "b", tag: "v_m" }],
    };

    // GIVEN: input(C4View)
    const view: C4View = chainView("m", "v_m");

    // WHEN
    // THEN
    expect(entryOf(input, view)).toBeUndefined();
  });

  it("returns undefined when the relations form a cycle and no such element exists", () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      relations: [...model.relations, { id: "d -> a", source: "d", target: "a", tag: "v_m" }],
    };

    // GIVEN: input(C4View)
    const view: C4View = chainView("m", "v_m");

    // WHEN
    // THEN
    expect(entryOf(input, view)).toBeUndefined();
  });
});
