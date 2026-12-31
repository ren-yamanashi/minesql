import { describe, expect, it } from "vite-plus/test";
import { startPool } from "../buffer-operate/pool";
import { STAGE, stagesOf } from "./checkpoint-figure";
import { pool } from "./levels";

describe("stagesOf", () => {
  it("shows the flush list with and without the block at its tail", () => {
    // WHEN
    const [before, after] = stagesOf(pool);

    // THEN
    expect(before.marks.map(({ id }) => id)).toEqual(pool.flush);
    expect(after.marks.map(({ id }) => id)).toEqual(pool.flush.slice(0, -1));
  });

  it("puts the blocks of a stage from left to right in the order of their LSNs, inside the stage", () => {
    // WHEN
    const stages = stagesOf(pool);

    // THEN
    for (const { left, marks } of stages) {
      const byLsn = marks.toSorted((a, b) => a.lsn - b.lsn);
      expect(byLsn.map(({ x }) => x)).toEqual(marks.map(({ x }) => x).toSorted((a, b) => a - b));
      expect(Math.min(...marks.map(({ x }) => x))).toBeGreaterThan(left);
      expect(Math.max(...marks.map(({ x }) => x))).toBeLessThan(left + STAGE.width);
    }
  });

  it("puts the checkpoint before the block at the tail, and further on once that block is written", () => {
    // WHEN
    const [before, after] = stagesOf(pool);

    // THEN
    for (const { left, marks, checkpoint } of [before, after]) {
      expect(checkpoint).toBeGreaterThan(left);
      expect(checkpoint).toBeLessThan(marks.at(-1)?.x ?? 0);
    }
    expect(after.checkpoint - after.left).toBeGreaterThan(before.checkpoint - before.left);
  });

  it("shows nothing for a pool without a dirty page", () => {
    // WHEN
    const stages = stagesOf(startPool());

    // THEN
    expect(stages).toEqual([]);
  });
});
