import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { bufferFlows, bufferRules } from "../model-text";
import { blockOf, isDirty, isOld, midpointOf, type Pool, startPool } from "../pool";
import { ruleTitle } from "../rule-title";
import { BLOCKS, FIRST_LSN, LSN_STEP, NEW_MIN, OLD_MIN_LENGTH, PAGES, TARGET } from "../scale";
import { after, type Operation, run } from "./run";
import type { Frame } from "./trace";

const reads = (...pages: number[]): Operation[] => pages.map((page) => ({ kind: "read", page }));
const modifies = (...pages: number[]): Operation[] => pages.map((page) => ({ kind: "modify", page }));
const upTo = (count: number): number[] => Array.from({ length: count }, (_, at) => at + 1);

const pagesOf = (pool: Pool, ids: readonly number[]): (number | undefined)[] => ids.map((id) => blockOf(pool, id).page);
const stepsOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ path }) => path.map(({ step, answer }) => (answer === undefined ? step : `${step}:${answer}`)));
const last = (frames: readonly Frame[]): Pool => frames.at(-1)?.pool as Pool;

/** A full pool without an eviction yet. The pages 7 and later went to the midpoint, as the test below checks. */
const full = after(startPool(), reads(...upTo(BLOCKS)));
const FULL = { new: [6, 5, 4, 3, 2, 7, 9], old: [10, 8, 1] };

describe("run", () => {
  it("reads a page into the block at the head of the free list, and to the head of a short LRU list", () => {
    // GIVEN
    const pool = after(startPool(), reads(1, 2));

    // WHEN
    const frames = run(pool, { kind: "read", page: 3 });

    // THEN
    expect(stepsOf(frames)).toEqual([
      "request",
      "in-table:no",
      "has-free:yes",
      "read",
      "insert-midpoint",
      "pin-latch",
      "is-old:no",
      "return",
    ]);
    expect(pagesOf(last(frames), last(frames).lru)).toEqual([3, 2, 1]);
    expect(last(frames).free).toHaveLength(BLOCKS - 3);
    expect(last(frames).table[3]).toBe(last(frames).lru[0]);
  });

  it("reads a page to the head of the Old Sublist once the LRU list has a midpoint", () => {
    // GIVEN
    const pool = after(startPool(), reads(...upTo(OLD_MIN_LENGTH)));

    // WHEN
    const read = last(run(pool, { kind: "read", page: 12 }));

    // THEN
    expect(blockOf(read, read.lru[midpointOf(read)]).page).toBe(12);
    expect(midpointOf(read)).toBeGreaterThanOrEqual(NEW_MIN);
  });

  it("fills the pool with the pages read first in the New Sublist and the page read first of all at the tail", () => {
    // WHEN
    const pages = pagesOf(full, full.lru);

    // THEN
    expect(pages).toEqual([...FULL.new, ...FULL.old]);
    expect(midpointOf(full)).toBe(FULL.new.length);
    expect(full.evictions).toBe(0);
  });

  it("does not read the data file for a page in the pool", () => {
    // WHEN
    const frames = run(full, { kind: "read", page: 4 });

    // THEN
    expect(stepsOf(frames)).not.toContain("read");
    expect(last(frames).evictions).toBe(full.evictions);
  });

  it("evicts the clean block at the tail when the free list is empty", () => {
    // WHEN
    const frames = run(full, { kind: "read", page: 11 });

    // THEN
    expect(stepsOf(frames)).toContain("scan-clean:yes");
    expect(last(frames).table[1]).toBeUndefined();
    expect(last(frames).table[11]).toBe(full.lru.at(-1));
    expect(last(frames).evictions).toBe(1);
  });

  it("passes a dirty block at the tail for a clean one within the scan", () => {
    // GIVEN
    const pool = after(full, modifies(1));

    // WHEN
    const read = last(run(pool, { kind: "read", page: 11 }));

    // THEN
    expect(read.table[1]).toBeDefined();
    expect(read.table[8]).toBeUndefined();
  });

  it("writes the dirty block at the tail itself when the scan finds no clean block", () => {
    // GIVEN
    const pool = after(full, modifies(...FULL.old));

    // WHEN
    const frames = run(pool, { kind: "read", page: 11 });

    // THEN
    expect(stepsOf(frames)).toEqual(expect.arrayContaining(["scan-clean:no", "flush-one", "write-copy", "write-page"]));
    expect(last(frames).table[1]).toBeUndefined();
    expect(last(frames).disk[1]).toBe(blockOf(pool, pool.table[1]).newestLsn);
    expect(last(frames).redoSynced).toBeGreaterThanOrEqual(last(frames).disk[1]);
    expect(last(frames).flush).toHaveLength(2);
  });

  it("promotes a block of the Old Sublist a second after its first access, once an eviction has happened", () => {
    // GIVEN
    const evicted = after(full, reads(11));
    const waited = after(evicted, [{ kind: "wait" }]);

    // WHEN
    const soon = run(evicted, { kind: "read", page: 11 });
    const late = run(waited, { kind: "read", page: 11 });
    const before = run(after(full, [{ kind: "wait" }]), { kind: "read", page: 1 });

    // THEN
    expect(stepsOf(soon)).not.toContain("promote");
    expect(stepsOf(late)).toContain("promote");
    expect(blockOf(last(late), last(late).lru[0]).page).toBe(11);
    expect(stepsOf(before)).not.toContain("promote");
  });

  it("moves a block of the New Sublist to the head only after evictions", () => {
    // GIVEN
    const evicted = after(full, reads(11));

    // WHEN
    const still = last(run(full, { kind: "read", page: 9 }));
    const moved = last(run(evicted, { kind: "read", page: 9 }));

    // THEN
    expect(still.lru).toEqual(full.lru);
    expect(blockOf(moved, moved.lru[0]).page).toBe(9);
  });

  it("puts a block into the flush list at its first modification only", () => {
    // WHEN
    const once = after(full, modifies(4));
    const twice = after(once, modifies(5, 4));

    // THEN
    expect(blockOf(once, once.table[4])).toMatchObject({ oldestLsn: FIRST_LSN, newestLsn: FIRST_LSN + LSN_STEP });
    expect(pagesOf(twice, twice.flush)).toEqual([5, 4]);
    expect(blockOf(twice, twice.table[4])).toMatchObject({ oldestLsn: FIRST_LSN, newestLsn: FIRST_LSN + 3 * LSN_STEP });
    expect(twice.disk[4]).toBeUndefined();
  });

  it("frees the tail of the LRU list and writes the oldest pages of the flush list in a round of the page cleaner", () => {
    // GIVEN
    const pool = after(full, modifies(4, 5, 6, 8));

    // WHEN
    const frames = run(pool, { kind: "clean" });

    // THEN
    const cleaned = last(frames);
    expect(pagesOf(cleaned, cleaned.free)).toEqual([undefined, undefined, undefined]);
    expect(FULL.old.map((page) => cleaned.table[page])).toEqual([undefined, undefined, undefined]);
    expect(pagesOf(cleaned, cleaned.flush)).toEqual([6]);
    expect(Object.keys(cleaned.disk).map(Number)).toEqual([4, 5, 8]);
    expect(isDirty(blockOf(cleaned, cleaned.table[4]))).toBe(false);
    expect(cleaned.clock).toBe(pool.clock + 1);
    expect(frames.at(-1)?.result).toBe(`${TARGET + 1} ページを書き出した`);
  });

  it("frees nothing from the LRU list when the free list is long enough", () => {
    // GIVEN
    const pool = after(startPool(), reads(1, 2, 3, 4));

    // WHEN
    const cleaned = last(run(pool, { kind: "clean" }));

    // THEN
    expect(cleaned.lru).toEqual(pool.lru);
  });
});

const operations = fc.array(
  fc.oneof(
    {
      weight: 4,
      arbitrary: fc.record({ kind: fc.constant("read" as const), page: fc.integer({ min: 1, max: PAGES }) }),
    },
    {
      weight: 4,
      arbitrary: fc.record({ kind: fc.constant("modify" as const), page: fc.integer({ min: 1, max: PAGES }) }),
    },
    { weight: 1, arbitrary: fc.constant({ kind: "clean" as const }) },
    { weight: 1, arbitrary: fc.constant({ kind: "wait" as const }) },
  ),
  { maxLength: 60 },
);

/** What breaks the shape of a buffer pool between two operations, or nothing. */
function problemsOf(pool: Pool): string[] {
  const problems: string[] = [];
  const placed = [...pool.free, ...pool.lru].toSorted((a, b) => a - b);
  if (placed.join() !== upTo(BLOCKS).join()) problems.push("a block is not in exactly one of the two lists");
  if (pool.ready !== undefined) problems.push("a block is left ready");
  const inTable = Object.entries(pool.table).map(([page, id]) => `${page}:${id}`);
  const inLru = pool.lru.map((id) => `${blockOf(pool, id).page}:${id}`);
  if (inTable.toSorted().join() !== inLru.toSorted().join()) problems.push("the page table is not the LRU list");
  if (pool.free.some((id) => blockOf(pool, id).page !== undefined)) problems.push("a free block has a page");
  const dirty = pool.blocks.filter(isDirty).map(({ id }) => id);
  if (dirty.toSorted().join() !== pool.flush.toSorted().join()) problems.push("the flush list is not the dirty blocks");
  const firsts = pool.flush.map((id) => blockOf(pool, id).oldestLsn as number);
  if (firsts.some((lsn, at) => at > 0 && lsn > firsts[at - 1])) problems.push("the flush list is not in order");
  if (pool.blocks.some(({ pins, latch, io }) => pins !== 0 || latch !== undefined || io !== "none"))
    problems.push("a block is left in use");
  if (Object.values(pool.disk).some((lsn) => lsn > pool.redoSynced)) problems.push("a page is ahead of the redo log");
  if (pool.lru.length >= OLD_MIN_LENGTH && midpointOf(pool) < NEW_MIN) problems.push("the New Sublist is too short");
  if (pool.lru.some((id, at) => isOld(pool, id) !== at >= midpointOf(pool))) problems.push("the midpoint is off");
  return problems;
}

describe("run, on any pool", () => {
  it("keeps the shape of the pool, follows the flows of the model, and names rules the model has", () => {
    fc.assert(
      fc.property(operations, (list) => {
        let pool = startPool();
        for (const operation of list) {
          // WHEN
          const frames = run(pool, operation);
          pool = last(frames);

          // THEN
          expect(problemsOf(pool)).toEqual([]);
          expect(missingEdgesIn(bufferFlows, frames)).toEqual([]);
          const refs = frames.flatMap(({ rules = [] }) => rules);
          expect(refs.filter((ref) => !isInRules(bufferRules, ref) || ruleTitle(ref.rule) === "")).toEqual([]);
        }
      }),
    );
  });
});
