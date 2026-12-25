import { describe, expect, it } from "vite-plus/test";
import type { Bounds, Invariant } from "./model";
import { limitsOf, rangesOf } from "./ranges";

const invariantOf = (bounds: Bounds | undefined, exceptions?: Invariant["exceptions"]): Invariant => ({
  shape: "invariant",
  of: "btree",
  source: { section: "", lines: [] },
  statement: "",
  bounds,
  exceptions,
});

describe("limitsOf", () => {
  it("gives the upper end of bounds that state no lower end, with the unit", () => {
    // GIVEN
    const rule = invariantOf({ max: 8126, unit: "バイト" });

    // WHEN
    const limits = limitsOf(rule);

    // THEN
    expect(limits).toEqual([{ label: undefined, side: "max", value: 8126, unit: "バイト" }]);
  });

  it("gives the lower end of bounds that state no upper end", () => {
    // GIVEN
    const rule = invariantOf({ min: 2 });

    // WHEN
    const limits = limitsOf(rule);

    // THEN
    expect(limits).toEqual([{ label: undefined, side: "min", value: 2, unit: "" }]);
  });

  it("labels the end of the bounds of an exception with the condition of the exception", () => {
    // GIVEN
    const rule = invariantOf(undefined, [{ when: "ルートのとき", statement: "", bounds: { max: 1, unit: "個" } }]);

    // WHEN
    const limits = limitsOf(rule);

    // THEN
    expect(limits).toEqual([{ label: "ルートのとき", side: "max", value: 1, unit: "個" }]);
  });

  it("gives nothing for bounds with both ends, which the ranges hold", () => {
    // GIVEN
    const rule = invariantOf({ min: 4, max: 8, unit: "個" });

    // WHEN
    const limits = limitsOf(rule);

    // THEN
    expect(limits).toEqual([]);
    expect(rangesOf(rule)).toEqual([{ label: "ふつう", min: 4, max: 8, unit: "個" }]);
  });
});

describe("rangesOf", () => {
  it("gives nothing for bounds with one end", () => {
    // GIVEN
    const rule = invariantOf({ max: 64 });

    // WHEN
    const ranges = rangesOf(rule);

    // THEN
    expect(ranges).toEqual([]);
  });
});
