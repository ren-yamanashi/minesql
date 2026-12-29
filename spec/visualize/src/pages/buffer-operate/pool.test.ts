import { describe, expect, it } from "vite-plus/test";
import {
  blockOf,
  evict,
  insertRead,
  isOld,
  isUntouchedAhead,
  midpointOf,
  moveToHead,
  oldLengthOf,
  type Pool,
  readMovesMidpoint,
  setBlock,
  startPool,
  takeFree,
} from "./pool";
import { BLOCKS, NEW_MIN, OLD_MIN_LENGTH } from "./scale";

const withPages = (count: number): Pool =>
  Array.from({ length: count }, (_, at) => at + 1).reduce(
    (pool, page) => insertRead(takeFree(pool), page),
    startPool(),
  );

describe("startPool", () => {
  it("has every block in the free list", () => {
    // WHEN
    const pool = startPool();

    // THEN
    expect(pool.free).toHaveLength(BLOCKS);
    expect(pool.lru).toEqual([]);
  });
});

describe("oldLengthOf", () => {
  it("is 0 until the list is long enough for a midpoint", () => {
    // WHEN
    const length = oldLengthOf(OLD_MIN_LENGTH - 1);

    // THEN
    expect(length).toBe(0);
  });

  it("is 378 / 1024 of the list, rounded down", () => {
    // WHEN
    const lengths = [6, 8, 9, 10].map(oldLengthOf);

    // THEN
    expect(lengths).toEqual([2, 2, 3, 3]);
  });

  it("leaves the New Sublist its blocks", () => {
    for (let length = OLD_MIN_LENGTH; length <= BLOCKS; length += 1) {
      // WHEN
      const old = oldLengthOf(length);

      // THEN
      expect(length - old).toBeGreaterThanOrEqual(NEW_MIN);
    }
  });
});

describe("insertRead", () => {
  it("adds the block at the head while the list has no midpoint", () => {
    // GIVEN
    const pool = withPages(3);

    // WHEN
    const read = insertRead(takeFree(pool), 9);

    // THEN
    expect(blockOf(read, read.lru[0]).page).toBe(9);
    expect(read.table[9]).toBe(read.lru[0]);
  });

  it("puts the block right after the head of the Old Sublist once the list has a midpoint", () => {
    for (let count = OLD_MIN_LENGTH; count < BLOCKS; count += 1) {
      // GIVEN
      const pool = withPages(count);
      const head = midpointOf(pool);

      // WHEN
      const read = insertRead(takeFree(pool), 12);

      // THEN
      expect(read.lru[head]).toBe(pool.lru[head]);
      expect(blockOf(read, read.lru[head + 1]).page).toBe(12);
      expect(isOld(read, read.lru[head + 1])).toBe(true);
      expect(read.ready).toBeUndefined();
    }
  });
});

describe("readMovesMidpoint", () => {
  it("tells the lengths at which the block read into becomes the head of the Old Sublist", () => {
    for (let count = 0; count < BLOCKS; count += 1) {
      // GIVEN
      const pool = withPages(count);

      // WHEN
      const moves = readMovesMidpoint(pool);

      // THEN
      const read = insertRead(takeFree(pool), 12);
      const isHead = midpointOf(read) < read.lru.length && blockOf(read, read.lru[midpointOf(read)]).page === 12;
      expect(moves).toBe(isHead);
    }
  });
});

describe("moveToHead", () => {
  it("puts the last block of the New Sublist into the Old Sublist when it takes one out of the Old Sublist", () => {
    // GIVEN
    const pool = withPages(BLOCKS);
    const promoted = pool.lru.at(-1) as number;
    const lastNew = pool.lru[midpointOf(pool) - 1];

    // WHEN
    const moved = moveToHead(pool, promoted);

    // THEN
    expect(moved.lru[0]).toBe(promoted);
    expect(isOld(moved, lastNew)).toBe(true);
  });
});

describe("isUntouchedAhead", () => {
  it("holds for a block that the read-ahead read a page into, until the first access to the block", () => {
    // GIVEN
    const [block] = insertRead(takeFree(startPool()), 1).blocks;
    const ahead = { ...block, isReadAhead: true };

    // WHEN
    const answers = [block, ahead, { ...ahead, accessedAt: 0 }].map(isUntouchedAhead);

    // THEN
    expect(answers).toEqual([false, true, false]);
  });

  it("does not hold for the block after its page is evicted", () => {
    // GIVEN
    const read = insertRead(takeFree(startPool()), 1);
    const [id] = read.lru;
    const pool = setBlock(read, id, { isReadAhead: true });

    // WHEN
    const evicted = evict(pool, id, "free");

    // THEN
    expect(isUntouchedAhead(blockOf(pool, id))).toBe(true);
    expect(isUntouchedAhead(blockOf(evicted, id))).toBe(false);
  });
});

describe("evict", () => {
  it("takes the page out of the block, the list and the page table, and counts the eviction", () => {
    // GIVEN
    const pool = withPages(BLOCKS);
    const id = pool.lru.at(-1) as number;
    const page = blockOf(pool, id).page as number;

    // WHEN
    const evicted = evict(pool, id, "free");

    // THEN
    expect(evicted.free).toEqual([id]);
    expect(evicted.lru).not.toContain(id);
    expect(evicted.table[page]).toBeUndefined();
    expect(blockOf(evicted, id).page).toBeUndefined();
    expect(evicted.evictions).toBe(1);
  });

  it("leaves the block ready for the page that takes its place", () => {
    // GIVEN
    const pool = withPages(BLOCKS);
    const id = pool.lru.at(-1) as number;

    // WHEN
    const evicted = evict(pool, id, "ready");

    // THEN
    expect(evicted.ready).toBe(id);
    expect(evicted.free).toEqual([]);
  });
});
