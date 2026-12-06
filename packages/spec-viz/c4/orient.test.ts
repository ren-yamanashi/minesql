import { describe, expect, it } from "vite-plus/test";
import { orientViews } from "./orient.ts";
import type { C4Model } from "./types.ts";

const chain = ["a", "b", "c", "d"];
const model: C4Model = {
  colors: {},
  elements: chain.map((id) => ({ fqn: id, kind: "container", title: id })),
  relations: chain.slice(1).map((id, index) => ({ source: chain[index] ?? "", target: id, tag: "overview" })),
  views: [{ id: "index", title: "全体像", direction: "TB", tag: "overview", include: chain.map((fqn) => ({ fqn })) }],
};

describe("orientViews", () => {
  it("lays a chain drawn top to bottom out left to right in a wide frame", async () => {
    const oriented = await orientViews(model, 3);
    expect(oriented.views.map((view) => view.direction)).toEqual(["LR"]);
  });

  it("keeps the flowchart's direction when it fits the frame better", async () => {
    const oriented = await orientViews(model, 1 / 3);
    expect(oriented.views.map((view) => view.direction)).toEqual(["TB"]);
  });

  it("changes nothing but the directions", async () => {
    const oriented = await orientViews(model, 3);
    expect({ ...oriented, views: oriented.views.map((view) => ({ ...view, direction: "TB" })) }).toEqual(model);
  });
});
