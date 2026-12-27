import { describe, expect, it } from "vite-plus/test";
import { parseHash } from "../../route/route";
import { nodeHref, placeOf, type Step } from "./place";
import { sampleTree } from "./sample";

const overview = parseHash("#/overview");
const [node] = sampleTree.nodes;

describe("placeOf", () => {
  it("reads back every step of a link", () => {
    // GIVEN
    const steps: Step[] = [
      { kind: "layout", name: "page" },
      { kind: "field", name: "下端レコード" },
      { kind: "directory", name: "" },
      { kind: "record", name: "70" },
    ];

    // WHEN
    const place = placeOf(parseHash(nodeHref(overview, node.id, steps)));

    // THEN
    expect(place).toEqual({ node, steps });
  });

  it("shows the tree when the link names a node the tree does not have", () => {
    // WHEN
    const place = placeOf(parseHash(nodeHref(overview, "none", [{ kind: "layout", name: "page" }])));

    // THEN
    expect(place).toEqual({ node: undefined, steps: [] });
  });
});
