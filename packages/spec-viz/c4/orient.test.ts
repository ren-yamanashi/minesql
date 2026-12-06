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
  it("入口が 1 つに決まらない図を、横長の枠では左から右へ並べる", async () => {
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

  it("入口が 1 つに決まらない図で、図の向きの方が枠に合えば、図の向きのままにする", async () => {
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

  it("全体像と入口が 1 つの図は、枠によらず上から下へ並べる", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = { ...model, views: model.views.map((view) => ({ ...view, direction: "LR" })) };

    // WHEN
    const result = await orientViews(input, 3);

    // THEN
    expect(result.views.map((view) => view.direction)).toEqual(["TB", "TB"]);
  });

  it("向きのほかは変えない", async () => {
    // WHEN
    const result = await orientViews(model, 3);

    // THEN
    expect({ ...result, views: result.views.map((view) => ({ ...view, direction: "TB" })) }).toEqual(model);
  });
});

describe("entryOf", () => {
  it("ビューの関係が始まり、どの関係も終わらない要素が 1 つなら、その要素を返す", () => {
    // GIVEN: input(C4View)
    const view: C4View = chainView("m", "v_m");

    // WHEN
    // THEN
    expect(entryOf(model, view)).toBe("a");
  });

  it("そのような要素が 2 つ以上あれば undefined を返す", () => {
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

  it("関係が輪になっていて、そのような要素がなければ undefined を返す", () => {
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
