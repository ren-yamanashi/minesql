import { describe, expect, it } from "vite-plus/test";
import { depthOf, type Mark } from "./marks";

describe("depthOf", () => {
  it("gives the mark further left the longer line", () => {
    // GIVEN
    const left: Mark = { kind: "last", node: "leaf", cells: 1, label: "" };
    const right: Mark = { kind: "position", node: "leaf", cells: 2, label: "" };

    // WHEN
    const depths = [left, right].map((mark) => depthOf(mark, [left, right]));

    // THEN
    expect(depths[0]).toBeGreaterThan(depths[1]);
  });
});
