import { describe, expect, it } from "vite-plus/test";
import { type Jump, lastJumpTo, withJump, withoutJumps } from "./jump.ts";

const a: Jump = { from: "a-box", to: "b" };
const b: Jump = { from: "b-box", to: "c" };

describe("withJump", () => {
  it("adds a jump after the others", () => {
    // GIVEN
    const jumps = [a];

    // WHEN
    const next = withJump(jumps, b);

    // THEN
    expect(next).toEqual([a, b]);
  });

  it("keeps the same jump made twice in a row once", () => {
    // GIVEN
    const jumps = [a];

    // WHEN
    const next = withJump(jumps, { ...a });

    // THEN
    expect(next).toBe(jumps);
  });
});

describe("lastJumpTo", () => {
  it("gives the last jump and the jumps before it when the last jump went to the part", () => {
    // GIVEN
    const jumps = [a, b];

    // WHEN
    const found = lastJumpTo(jumps, "c");

    // THEN
    expect(found).toEqual({ jump: b, rest: [a] });
  });

  it("gives nothing when the last jump went elsewhere", () => {
    // GIVEN
    const jumps = [a, b];

    // WHEN
    const found = lastJumpTo(jumps, "b");

    // THEN
    expect(found).toBeUndefined();
  });
});

describe("withoutJumps", () => {
  it("forgets the jumps from or to the elements that are gone", () => {
    // GIVEN
    const jumps = [a, b, { from: "x", to: "y" }];

    // WHEN
    const left = withoutJumps(jumps, new Set(["b", "b-box"]));

    // THEN
    expect(left).toEqual([{ from: "x", to: "y" }]);
  });
});
