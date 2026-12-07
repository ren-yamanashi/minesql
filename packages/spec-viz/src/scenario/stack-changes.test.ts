import { describe, expect, it } from "vite-plus/test";
import { stackChanges } from "./stack-changes.ts";

const ok = { label: "no_error", status: "失敗状態でない" };
const failed = { label: "no_error", status: "失敗状態" };

describe("stackChanges", () => {
  it("finds the block pushed on top", () => {
    // WHEN
    const result = stackChanges([ok], [ok, ok]);

    // THEN
    expect(result).toEqual({ popped: [], pushed: [1], changed: [] });
  });

  it("finds the block popped and a block below it that changed in the same step", () => {
    // WHEN
    const result = stackChanges([ok, failed], [failed]);

    // THEN
    expect(result).toEqual({ popped: [failed], pushed: [], changed: [0] });
  });

  it("lists the blocks popped from the top down, and a block without a label as differing from one with", () => {
    // WHEN
    const result = [stackChanges([ok, failed, ok], []), stackChanges([failed], [{ status: "失敗状態" }])];

    // THEN
    expect(result).toEqual([
      { popped: [ok, failed, ok], pushed: [], changed: [] },
      { popped: [], pushed: [], changed: [0] },
    ]);
  });

  it("finds no change between equal stacks", () => {
    // WHEN
    const result = stackChanges([ok, failed], [{ ...ok }, { ...failed }]);

    // THEN
    expect(result).toEqual({ popped: [], pushed: [], changed: [] });
  });
});
