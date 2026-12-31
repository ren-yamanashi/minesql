import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { bufferFlows, bufferRules } from "../model-text";
import { blockOf, type Copy, isDirty, isOld, isUntouchedAhead, midpointOf, type Pool, startPool } from "../pool";
import { ruleTitle } from "../rule-title";
import {
  AHEAD_MISSES,
  AHEAD_UNIT,
  AVERAGE_ROUNDS,
  BATCH_PAGES,
  BLOCKS,
  CLEANER_DEPTH,
  FIRST_LSN,
  IO_CAPACITY,
  IO_CAPACITY_MAX,
  LRU_MIN,
  LSN_STEP,
  MOVE_AFTER,
  NEW_MIN,
  OLD_MIN_LENGTH,
  PAGES,
} from "../scale";
import { after, type Operation, run } from "./run";
import { type Frame, MIDPOINT_MOVED } from "./trace";

const reads = (...pages: number[]): Operation[] => pages.map((page) => ({ kind: "read", page }));
const modifies = (...pages: number[]): Operation[] => pages.map((page) => ({ kind: "modify", page }));
const upTo = (count: number): number[] => Array.from({ length: count }, (_, at) => at + 1);

const pagesOf = (pool: Pool, ids: readonly number[]): (number | undefined)[] => ids.map((id) => blockOf(pool, id).page);
const stepsOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ path }) => path.map(({ step, answer }) => (answer === undefined ? step : `${step}:${answer}`)));
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ rules = [] }) => rules.map(({ rule }) => rule));
const partOf = (frames: readonly Frame[], id: string): string | undefined =>
  frames.flatMap(({ rules = [] }) => rules).find(({ rule }) => rule === id)?.part;
const last = (frames: readonly Frame[]): Pool => frames.at(-1)?.pool as Pool;
/** The blocks that the picture tags as read ahead. */
const taggedIn = (pool: Pool): number[] => pool.blocks.filter(isUntouchedAhead).map(({ id }) => id);

/** The notes of the blocks read into past the midpoint that say the midpoint moved when it did not, or do not say so when it did. */
function wrongMidpointNotesIn(pool: Pool, frames: readonly Frame[]): string[] {
  return frames.flatMap(({ pool: read, note = "" }, at) => {
    const before = at === 0 ? pool : frames[at - 1].pool;
    const pages = Object.keys(read.table).filter((page) => before.table[Number(page)] === undefined);
    if (pages.length !== 1 || !note.includes("Old Sublist の先頭のブロックの直後")) return [];
    const isHead = read.lru[midpointOf(read)] === read.table[Number(pages[0])];
    return note.includes(MIDPOINT_MOVED) === isHead ? [] : [note];
  });
}

const wait: Operation = { kind: "wait" };

/** The steps of a round of the page cleaner with work of the server, a second after the round before. */
const ROUND = ["wait", "is-active:yes", "is-timed:yes", "target", "scan-lru", "handle-lru", "flush-list"];

/** An order to read pages in without a read-ahead: the last page of a unit comes before the others of the unit. */
const APART = [4, 1, 2, 3, 8, 5, 6, 7, 12, 9, 10, 11, 16, 13];
/** A full pool without an eviction yet. The pages read seventh and later went right after the head of the Old Sublist, as the test below checks. */
const full = after(startPool(), reads(...APART));
const FULL = { new: [5, 8, 3, 2, 1, 6, 7, 9, 11], old: [16, 13, 10, 12, 4] };
/** The full pool with the same LRU list, after the first round of the page cleaner that decides the pages to write. */
const settled = after(startPool(), [...reads(APART[0]), { kind: "clean" }, ...reads(...APART.slice(1))]);
/** The pages that the full pool does not have, neither of which is at an end of its unit. */
const [ABSENT, OTHER_ABSENT] = [14, 15];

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
      "insert-midpoint",
      "read",
      "pin-latch",
      "is-evicted:no",
      "first-access",
      "is-before-rollback:no",
      "is-border:no",
      "skip",
      "return",
    ]);
    expect(pagesOf(last(frames), last(frames).lru)).toEqual([3, 2, 1]);
    expect(last(frames).free).toHaveLength(BLOCKS - 3);
    expect(last(frames).table[3]).toBe(last(frames).lru[0]);
  });

  it("reads a page to the place right after the head of the Old Sublist once the LRU list has a midpoint", () => {
    // GIVEN
    const pool = after(startPool(), reads(...APART.slice(0, OLD_MIN_LENGTH + 2)));
    const head = midpointOf(pool);

    // WHEN
    const read = last(run(pool, { kind: "read", page: ABSENT }));

    // THEN
    expect(read.lru[head]).toBe(pool.lru[head]);
    expect(blockOf(read, read.lru[head + 1]).page).toBe(ABSENT);
    expect(isOld(read, read.lru[head + 1])).toBe(true);
    expect(midpointOf(read)).toBeGreaterThanOrEqual(NEW_MIN);
  });

  it("says that the midpoint moved only when the block read into becomes the head of the Old Sublist", () => {
    for (let count = OLD_MIN_LENGTH; count < BLOCKS; count += 1) {
      // GIVEN
      const pool = after(startPool(), reads(...APART.slice(0, count)));

      // WHEN
      const frames = run(pool, { kind: "read", page: ABSENT });

      // THEN
      const read = last(frames);
      const isHead = blockOf(read, read.lru[midpointOf(read)]).page === ABSENT;
      expect(frames.some(({ note }) => note?.includes(MIDPOINT_MOVED) ?? false)).toBe(isHead);
    }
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
    const frames = run(full, { kind: "read", page: ABSENT });

    // THEN
    const [tail] = FULL.old.slice(-1);
    expect(stepsOf(frames)).toContain("scan-clean:yes");
    expect(last(frames).table[tail]).toBeUndefined();
    expect(last(frames).table[ABSENT]).toBe(full.lru.at(-1));
    expect(last(frames).evictions).toBe(1);
    expect(last(frames).isWoken).toBeUndefined();
  });

  it("passes a dirty block at the tail for a clean one within the scan", () => {
    // GIVEN
    const [beforeTail, tail] = FULL.old.slice(-2);
    const pool = after(full, modifies(tail));

    // WHEN
    const read = last(run(pool, { kind: "read", page: ABSENT }));

    // THEN
    expect(read.table[tail]).toBeDefined();
    expect(read.table[beforeTail]).toBeUndefined();
  });

  it("writes the dirty block at the tail itself when the scan finds no clean block", () => {
    // GIVEN
    const [tail] = FULL.old.slice(-1);
    const pool = after(full, modifies(...FULL.old));

    // WHEN
    const frames = run(pool, { kind: "read", page: ABSENT });

    // THEN
    expect(stepsOf(frames)).toEqual(
      expect.arrayContaining(["scan-clean:no", "flush-one", "write-copy", "is-direct:yes", "write-page"]),
    );
    expect(missingEdgesIn(bufferFlows, frames)).toEqual([]);
    expect(rulesOf(frames)).toContain("wake-cleaner");
    expect(last(frames).isWoken).toBe(true);
    expect(last(frames).table[tail]).toBeUndefined();
    expect(last(frames).disk[tail]).toBe(blockOf(pool, pool.table[tail]).newestLsn);
    expect(last(frames).redoSynced).toBeGreaterThanOrEqual(last(frames).disk[tail]);
    expect(last(frames).flush).toHaveLength(FULL.old.length - 1);
    expect(last(frames).copies?.lru?.map(({ page }) => page)).toEqual([tail]);
    expect(last(frames).copies?.flush).toBeUndefined();
  });

  it("keeps the copy of a single page flush until the data file is synced", () => {
    // GIVEN
    const pool = after(full, modifies(...FULL.old));

    // WHEN
    const frames = run(pool, { kind: "read", page: ABSENT });

    // THEN
    const write = frames.findIndex(({ path }) => path.some(({ step }) => step === "write-page"));
    const sync = frames.findIndex(({ text }) => text === "データファイルを同期する");
    expect(sync).toBe(write + 1);
    expect(frames[write].pool.unsynced).toBe("lru");
    expect(frames[sync].pool.unsynced).toBeUndefined();
    expect(rulesOf(frames)).toContain("dblwr-reuse");
  });

  it("promotes a block of the Old Sublist a second after its first access, once an eviction has happened", () => {
    // GIVEN
    const [tail] = FULL.old.slice(-1);
    const evicted = after(full, reads(ABSENT));
    const waited = after(evicted, [wait]);
    const evictedLater = after(full, [wait, ...reads(ABSENT)]);

    // WHEN
    const soon = run(evicted, { kind: "read", page: ABSENT });
    const late = run(waited, { kind: "read", page: ABSENT });
    const soonLater = run(evictedLater, { kind: "read", page: ABSENT });
    const before = run(after(full, [wait]), { kind: "read", page: tail });

    // THEN
    expect(stepsOf(soon)).not.toContain("promote");
    expect(stepsOf(late)).toContain("promote");
    expect(blockOf(last(late), last(late).lru[0]).page).toBe(ABSENT);
    // THEN the time of the first access stays that of the first access
    expect(waited.clock).toBe(1);
    expect(blockOf(last(late), last(late).lru[0]).accessedAt).toBe(0);
    // THEN a second access in the second of the first one does not promote, whatever the second is
    expect(blockOf(evictedLater, evictedLater.table[ABSENT]).accessedAt).toBe(1);
    expect(stepsOf(soonLater)).not.toContain("promote");
    expect(partOf(soonLater, "promote-old")).toBe("rows.3");
    expect(stepsOf(before)).not.toContain("promote");
    expect(stepsOf(before)).toContain("is-evicted:no");
    expect(partOf(before, "promote-old")).toBe("rows.1");
  });

  it("names the rule of the promotion only for a block of the Old Sublist before the first eviction", () => {
    // GIVEN
    const [youngPage] = FULL.new.slice(-1);
    const [oldPage] = FULL.old.slice(-1);

    // WHEN
    const [young, old] = [youngPage, oldPage].map((page) => run(full, { kind: "read", page }));

    // THEN
    expect(stepsOf(young)).toContain("is-evicted:no");
    expect(rulesOf(young)).not.toContain("promote-old");
    expect(partOf(old, "promote-old")).toBe("rows.1");
  });

  it("names the row of a changed page when it releases the latch of a change, and the other row for a read", () => {
    // WHEN
    const [read, modified] = (["read", "modify"] as const).map((kind) => run(full, { kind, page: 4 }));

    // THEN
    expect(partOf(read, "latch-release")).toBe("rows.2");
    expect(partOf(modified, "latch-release")).toBe("rows.1");
  });

  it("moves a block of the New Sublist to the head only after enough evictions", () => {
    // GIVEN
    const [other, page] = FULL.new.slice(-2);
    const once = after(full, reads(ABSENT));
    const enough = after(full, reads(ABSENT, OTHER_ABSENT));
    const passed = after(enough, reads(page, other));

    // WHEN
    const still = last(run(full, { kind: "read", page }));
    const stillOnce = last(run(once, { kind: "read", page }));
    const moved = last(run(enough, { kind: "read", page }));
    const stillPassed = last(run(passed, { kind: "read", page }));

    // THEN
    expect(enough.evictions).toBe(MOVE_AFTER);
    expect(still.lru).toEqual(full.lru);
    expect(stillOnce.lru).toEqual(once.lru);
    expect(blockOf(moved, moved.lru[0]).page).toBe(page);
    // THEN a block that left the head counts the evictions from its move to the head, and there were none
    expect(pagesOf(passed, passed.lru.slice(0, 2))).toEqual([other, page]);
    expect(stillPassed.lru).toEqual(passed.lru);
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

  it("moves the redo log on before it records the LSN in the block and puts the block into the flush list", () => {
    // WHEN
    const frames = run(full, { kind: "modify", page: 4 });

    // THEN
    const logged = frames.find(({ path }) => path.some(({ step }) => step === "log")) as Frame;
    expect(logged.pool.lsn).toBe(FIRST_LSN + LSN_STEP);
    expect(blockOf(logged.pool, logged.pool.table[4]).newestLsn).toBeUndefined();
    expect(logged.pool.flush).toEqual([]);
    expect(rulesOf([logged])).toContain("record-after-redo-copy");
    expect(blockOf(last(frames), last(frames).table[4]).newestLsn).toBe(FIRST_LSN + LSN_STEP);
    expect(last(frames).flush).toEqual([last(frames).table[4]]);
  });

  it("frees the tail of the LRU list and writes the oldest pages of the flush list in a round of the page cleaner", () => {
    // GIVEN
    const tail = FULL.old.slice(-3);
    const pool = after(settled, modifies(1, 2, 3, tail[1]));

    // WHEN
    const frames = run(pool, { kind: "clean" });

    // THEN
    const cleaned = last(frames);
    expect(pagesOf(settled, settled.lru)).toEqual([...FULL.new, ...FULL.old]);
    expect(pagesOf(cleaned, cleaned.free)).toEqual([undefined, undefined, undefined]);
    expect(tail.map((page) => cleaned.table[page])).toEqual([undefined, undefined, undefined]);
    expect(pagesOf(cleaned, cleaned.flush)).toEqual([]);
    expect(Object.keys(cleaned.disk).map(Number)).toEqual([1, 2, 3, tail[1]]);
    expect(isDirty(blockOf(cleaned, cleaned.table[1]))).toBe(false);
    expect(cleaned.clock).toBe(pool.clock + 1);
    expect(frames.at(-1)?.result).toBe("4 ページを書き出した");
  });

  it("decides the pages to write from the flush list before it looks at the tail of the LRU list", () => {
    // GIVEN
    const tail = FULL.old.slice(-3);
    const pool = after(full, modifies(1, 2, 3, tail[1]));

    // WHEN
    const frames = run(pool, { kind: "clean" });

    // THEN
    const round = stepsOf(frames).filter((step) => ROUND.includes(step));
    expect(round).toEqual(ROUND);
    const decided = frames.find(({ path }) => path.some(({ step }) => step === "target")) as Frame;
    expect(decided.pool.flush).toEqual(pool.flush);
    expect(decided.pool.free).toEqual(pool.free);
    expect(rulesOf(frames)).toContain("target-before-scan");
    expect(rulesOf(frames)).not.toContain("woken-round");
  });

  it("takes the pages to write from the flush list from the rate of dirty pages, with no share under its lower limit", () => {
    // GIVEN
    const few = after(settled, modifies(1));
    const some = after(settled, modifies(1, 2, 3));
    const many = after(settled, modifies(1, 2, 3, 5, 6, 7, 8, 9));

    // WHEN
    const [fewFrames, someFrames, manyFrames] = [few, some, many].map((pool) => run(pool, { kind: "clean" }));

    // THEN
    // 1 of 15 is under 10%. 3 of 15 are 20%, for 21% of the capacity of 30: 6 / 3. 8 of 15 are 53.3%, for 58%: 17 / 3.
    // A target of 1 or more asks the only instance for one page more
    expect(pagesOf(last(fewFrames), last(fewFrames).flush)).toEqual([1]);
    expect(pagesOf(last(someFrames), last(someFrames).flush)).toEqual([]);
    expect(pagesOf(last(manyFrames), last(manyFrames).flush)).toEqual([9, 8]);
    expect(rulesOf(fewFrames)).not.toContain("request-pages");
    expect(rulesOf(manyFrames)).toContain("request-pages");
    expect(rulesOf(someFrames)).toEqual(expect.arrayContaining(["dirty-page-rate", "dirty-ratio", "flush-target"]));
    expect(partOf(fewFrames, "dirty-ratio")).toBe("cases.1");
    expect(partOf(someFrames, "dirty-ratio")).toBe("otherwise");
    expect(fewFrames.at(-1)?.result).toBe("書き出したページは無い");
  });

  it("writes nothing from the flush list in the first round after a start that decides the pages to write", () => {
    // GIVEN
    const pool = after(full, modifies(1, 2, 3, 5, 6, 7, 8, 9));
    const restarted = after(settled, [{ kind: "restart" }, ...modifies(1, 2, 3, 5, 6, 7, 8, 9)]);

    // WHEN
    const [frames, afterRestart] = [pool, restarted].map((one) => run(one, { kind: "clean" }));
    const next = run(after(last(frames), modifies(1)), { kind: "clean" });

    // THEN
    expect([pool.targetLsn, restarted.targetLsn]).toEqual([undefined, undefined]);
    for (const first of [frames, afterRestart]) {
      expect(stepsOf(first).filter((step) => ROUND.includes(step))).toEqual(ROUND);
      expect(partOf(first, "target-inputs")).toBe("exceptions.1");
      expect(rulesOf(first)).not.toContain("flush-target");
      expect(rulesOf(first)).not.toContain("request-pages");
    }
    expect(last(frames).flush).toEqual(pool.flush);
    expect(last(frames).targetLsn).toBe(pool.lsn);
    expect(rulesOf(next)).toContain("flush-target");
  });

  it("writes nothing from the flush list in a round without a change of a page since the round that decided the pages to write before", () => {
    // GIVEN the round before leaves dirty pages, and a read makes work of the server without moving the LSN
    const pool = after(settled, [...modifies(1, 2, 3, 5, 6, 7, 8, 9), { kind: "clean" }, ...reads(1)]);

    // WHEN
    const frames = run(pool, { kind: "clean" });
    const next = run(after(last(frames), modifies(1)), { kind: "clean" });

    // THEN
    expect(pool.flush.length).toBeGreaterThan(0);
    expect(pool.targetLsn).toBe(pool.lsn);
    expect(stepsOf(frames).filter((step) => ROUND.includes(step))).toEqual(ROUND);
    expect(partOf(frames, "target-inputs")).toBe("exceptions.2");
    expect(rulesOf(frames)).not.toContain("flush-target");
    expect(last(frames).flush).toEqual(pool.flush);
    expect(rulesOf(next)).toContain("flush-target");
    expect(last(next).flush).toEqual([]);
  });

  it("compares the LSN with that of the round that updated the averages before, every so many rounds as the page says", () => {
    for (const rounds of [1, 2, 3]) {
      // GIVEN the first round that decides the pages to write, rounds after a change each, and a read that moves no LSN
      const changed = Array.from({ length: rounds }, (): Operation[] => [...modifies(1), { kind: "clean" }]).flat();
      const pool = after(settled, [...changed, ...reads(1)]);

      // WHEN
      const frames = run(pool, { kind: "clean" });

      // THEN
      const hasUpdated = rounds % AVERAGE_ROUNDS === 0;
      expect(partOf(frames, "target-inputs")).toBe(hasUpdated ? "exceptions.2" : undefined);
    }
  });

  it("takes the SX latch before it marks the block as being written from the tail of the LRU list, and after from the flush list", () => {
    // GIVEN
    const [, tail] = FULL.old.slice(-3);
    const fromLru = after(settled, modifies(tail));
    const fromFlushList = after(settled, modifies(1, 2, 3));

    // WHEN
    const [lruFrames, flushFrames] = [fromLru, fromFlushList].map((pool) => run(pool, { kind: "clean" }));

    // THEN
    const statesOf = (frames: readonly Frame[], pool: Pool, page: number) =>
      frames.map((frame) => blockOf(frame.pool, pool.table[page])).map(({ latch, io }) => `${latch ?? "-"} ${io}`);
    const changesOf = (states: string[]) => states.filter((state, at) => state !== states[at - 1]);
    expect(changesOf(statesOf(lruFrames, fromLru, tail))).toEqual([
      "- none",
      "SX none",
      "SX write",
      "SX none",
      "- none",
    ]);
    expect(changesOf(statesOf(flushFrames, fromFlushList, 1))).toEqual([
      "- none",
      "- write",
      "SX write",
      "SX none",
      "- none",
    ]);
    expect(partOf(lruFrames, "flush-latch-wait")).toBe("rows.LRU の末尾からの書き出しと単一ページフラッシュ");
    expect(partOf(flushFrames, "flush-latch-wait")).toBe("rows.フラッシュリストからの書き出し");
  });

  it("releases the SX latch of a written block after the block is clean and out of the flush list", () => {
    // GIVEN a pool for a write from the flush list, and one for a write by the thread that asks for a page
    const fromFlushList = after(settled, modifies(1, 2, 3));
    const single = after(full, modifies(...FULL.old));

    // WHEN
    const cleanerFrames = run(fromFlushList, { kind: "clean" });
    const singleFrames = run(single, { kind: "read", page: ABSENT });

    // THEN
    const steps = stepsOf(cleanerFrames);
    expect(steps.slice(steps.indexOf("clean"), steps.indexOf("clean") + 3)).toEqual([
      "clean",
      "release-latch",
      "is-lru:no",
    ]);
    const cleaned = cleanerFrames.find(({ path }) => path.some(({ step }) => step === "clean")) as Frame;
    const block = blockOf(cleaned.pool, fromFlushList.table[1]);
    expect([block.latch, block.io, isDirty(block)]).toEqual(["SX", "none", false]);
    expect(cleaned.pool.flush).not.toContain(block.id);
    expect(latchProblemsIn(fromFlushList, cleanerFrames)).toEqual([]);
    expect(latchProblemsIn(single, singleFrames)).toEqual([]);
    expect(rulesOf(singleFrames)).toContain("clean-after-write");
    expect(partOf(singleFrames.toReversed(), "clean-after-write")).toBe("then.3");
  });

  it("shows the SX latch, the state of being written with the redo log, and the copy as steps apart in a single page flush", () => {
    // GIVEN
    const [tail] = FULL.old.slice(-1);
    const pool = after(full, modifies(...FULL.old));
    const id = pool.table[tail];

    // WHEN
    const frames = run(pool, { kind: "read", page: ABSENT });

    // THEN
    const start = frames.findIndex((frame) => blockOf(frame.pool, id).latch === "SX");
    const shown = frames.slice(start, start + 3).map(({ pool: { redoSynced, copies, blocks } }) => ({
      io: blocks.find((block) => block.id === id)?.io,
      isLogged: redoSynced >= (blockOf(pool, id).newestLsn as number),
      copied: copies?.lru?.map(({ page }) => page),
    }));
    expect(shown).toEqual([
      { io: "none", isLogged: false, copied: undefined },
      { io: "write", isLogged: true, copied: undefined },
      { io: "write", isLogged: true, copied: [tail] },
    ]);
    expect(partOf(frames.slice(start), "flush-latch-wait")).toBe("rows.LRU の末尾からの書き出しと単一ページフラッシュ");
    expect(rulesOf(frames.slice(start + 1, start + 2))).toContain("wal-before-page");
  });

  it("writes the copies of a batch in one write, when the batch is full and at the end of the pages to write", () => {
    // GIVEN 6 of 15 are 40%, for 43% of the capacity of 30: 12 / 3, and one page more
    const pool = after(settled, modifies(1, 2, 3, 5, 6, 7));

    // WHEN
    const frames = run(pool, { kind: "clean" });

    // THEN
    const writes = frames.filter(({ path }) => path.some(({ step }) => step === "write-copies"));
    expect(writes.map(({ pool: written }) => written.copies?.flush?.map(({ page }) => page))).toEqual([
      [1, 2, 3, 5],
      [6],
    ]);
    expect(writes[0].pool.copies?.flush).toHaveLength(BATCH_PAGES);
    expect(last(frames).copies?.lru).toBeUndefined();
    expect(writes[0].pool.disk[1]).toBeUndefined();
    expect(stepsOf(frames).filter((step) => step === "is-full:no")).toHaveLength(BATCH_PAGES - 1);
    expect(Object.keys(last(frames).disk).map(Number)).toEqual([1, 2, 3, 5, 6]);
  });

  it("keeps the copies of a batch until the data file is synced, before the copies of the next batch", () => {
    // GIVEN two batches from the flush list
    const pool = after(settled, modifies(1, 2, 3, 5, 6, 7));

    // WHEN
    const frames = run(pool, { kind: "clean" });

    // THEN
    const indexes = (matches: (frame: Frame) => boolean) => frames.flatMap((frame, at) => (matches(frame) ? [at] : []));
    const copies = indexes(({ path }) => path.some(({ step }) => step === "write-copies"));
    const syncs = indexes(({ text }) => text === "データファイルを同期する");
    const kept = frames.map(({ pool: { unsynced } }) => unsynced === "flush");
    expect([copies[0], syncs[0], copies[1], syncs[1]]).toEqual([...copies, ...syncs].toSorted((a, b) => a - b));
    expect(kept.slice(copies[0], syncs[0])).not.toContain(false);
    expect(kept[syncs[0]]).toBe(false);
    expect(last(frames).unsynced).toBeUndefined();
  });

  it("writes the copies of the pages from the tail of the LRU list and of those from the flush list to the files for each", () => {
    // GIVEN
    const tail = FULL.old.slice(-3);
    const pool = after(settled, modifies(1, 2, 3, tail[1]));

    // WHEN
    const frames = run(pool, { kind: "clean" });

    // THEN
    const writes = frames.filter(({ path }) => path.some(({ step }) => step === "write-copies"));
    const pagesOf = (copies: readonly Copy[] | undefined) => copies?.map(({ page }) => page);
    expect(writes.map(({ pool: written }) => pagesOf(written.copies?.lru))).toEqual([[tail[1]], [tail[1]]]);
    expect(writes.map(({ pool: written }) => pagesOf(written.copies?.flush))).toEqual([undefined, [1, 2, 3]]);
    expect(writes.map((frame) => partOf([frame], "dblwr-files"))).toEqual([
      "rows.番号が奇数のファイル",
      "rows.番号が偶数のファイル",
    ]);
  });

  it("writes the flush list alone in a round without a request since the round before", () => {
    // GIVEN
    const tail = FULL.old.slice(-1);
    const pool = after(full, [...modifies(1, 2, 3, 5, 6, 7, 8, 9, ...tail), { kind: "clean" }, wait]);

    // WHEN
    const frames = run(pool, { kind: "clean" });
    const again = run(after(last(frames), reads(1)), { kind: "clean" });

    // THEN
    expect(pool.flush.length).toBeGreaterThan(0);
    expect(stepsOf(frames).slice(0, 4)).toEqual(["wait", "is-active:no", "is-idle-timed:yes", "idle-flush"]);
    expect(stepsOf(frames)).not.toContain("scan-lru");
    expect(stepsOf(frames)).not.toContain("target");
    expect(last(frames).flush).toEqual([]);
    expect(last(frames).lru).toEqual(pool.lru);
    expect(stepsOf(again)).toContain("is-active:yes");
  });

  it("frees the tail of the LRU list and leaves the flush list in a round that a thread without a free block woke", () => {
    // GIVEN
    const tail = FULL.old.slice(-3);
    const dirty = after(full, modifies(...tail, 1, 2, 3));
    const pool = after(dirty, reads(ABSENT));

    // WHEN
    const frames = run(pool, { kind: "wake" });
    const next = run(last(frames), { kind: "clean" });

    // THEN
    const cleaned = last(frames);
    expect([dirty.isWoken, pool.isWoken, cleaned.isWoken]).toEqual([undefined, true, false]);
    expect(stepsOf(frames).slice(0, 5)).toEqual(["wait", "is-active:yes", "is-timed:no", "no-target", "scan-lru"]);
    expect(stepsOf(frames)).not.toContain("target");
    expect(rulesOf(frames)).toEqual(expect.arrayContaining(["cleaner-wake", "woken-round"]));
    expect(cleaned.clock).toBe(pool.clock);
    expect(cleaned.free.length).toBeGreaterThan(pool.free.length);
    expect(pagesOf(cleaned, cleaned.flush)).toEqual(
      pagesOf(pool, pool.flush).filter((page) => !tail.includes(page as number)),
    );
    expect(cleaned.copies?.flush).toEqual(pool.copies?.flush);
    expect(stepsOf(next).slice(0, 3)).toEqual(["wait", "is-active:yes", "is-timed:yes"]);
  });

  it("forgets that a thread woke the page cleaner in the round a second after the one before", () => {
    // GIVEN
    const pool = after(full, [...modifies(...FULL.old.slice(-3)), ...reads(ABSENT)]);

    // WHEN
    const cleaned = last(run(pool, { kind: "clean" }));

    // THEN
    expect([pool.isWoken, cleaned.isWoken]).toEqual([true, false]);
  });

  it("leaves the pool as it is when no thread woke the page cleaner", () => {
    // GIVEN
    const pool = after(full, modifies(1, 2, 3));

    // WHEN
    const frames = run(pool, { kind: "wake" });

    // THEN
    expect(stepsOf(frames)).toEqual([]);
    expect(rulesOf(frames)).toEqual([]);
    expect(last(frames)).toEqual(pool);
    expect(frames.at(-1)?.result).toBe("書き出したページは無い");
  });

  it("wakes the page cleaner when a read-ahead writes a page by itself to get a block", () => {
    // GIVEN the page 12 is read ahead, and the dirty pages fill the tail of the LRU list
    const ahead = after(startPool(), reads(...upTo(11)));
    const tail = (pagesOf(ahead, ahead.lru.slice(-5)) as number[]).filter((page) => page !== 12);
    const pool = after(ahead, modifies(...tail));

    // WHEN
    const frames = run(pool, { kind: "read", page: 12 });

    // THEN
    expect(pool.isWoken).toBeUndefined();
    expect(stepsOf(frames)).toEqual(expect.arrayContaining(["in-table:yes", "read-unit", "write-copy"]));
    expect(stepsOf(frames)).not.toContain("flush-one");
    expect(rulesOf(frames)).toContain("wake-cleaner");
    expect(last(frames).isWoken).toBe(true);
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

describe("run, at the first access to a page", () => {
  const AHEAD = ["is-linked:yes", "is-next-border:yes", "is-outside:no", ...upTo(AHEAD_UNIT).map(() => "read-unit")];

  it("reads the next unit ahead when the page is the last of its unit and the others were accessed before it", () => {
    // GIVEN
    const pool = after(startPool(), reads(1, 2, 3));

    // WHEN
    const frames = run(pool, { kind: "read", page: 4 });

    // THEN
    const read = last(frames);
    expect(stepsOf(frames)).toEqual(
      expect.arrayContaining([
        "first-access",
        "is-before-rollback:no",
        "is-border:yes",
        "is-trx-sys:no",
        "is-space-open:yes",
        "is-unit-outside:no",
        "is-pending:no",
        "is-missed:no",
        ...AHEAD,
      ]),
    );
    expect(stepsOf(frames).filter((step) => step === "read-unit")).toHaveLength(AHEAD_UNIT);
    const ahead = [5, 6, 7, 8].map((page) => blockOf(read, read.table[page]));
    expect(ahead.map(({ page, pins, io, accessedAt }) => ({ page, pins, io, accessedAt }))).toEqual(
      [5, 6, 7, 8].map((page) => ({ page, pins: 0, io: "none", accessedAt: undefined })),
    );
    expect(read.free).toHaveLength(BLOCKS - 8);
    expect(frames.filter(({ note }) => note?.includes(MIDPOINT_MOVED) ?? false)).toHaveLength(2);
    expect(wrongMidpointNotesIn(pool, frames)).toEqual([]);
  });

  it("reads the unit before ahead when the page is the first of its unit and the others were accessed before it", () => {
    // GIVEN
    const pool = after(startPool(), reads(8, 7, 6));

    // WHEN
    const frames = run(pool, { kind: "read", page: 5 });

    // THEN
    expect(stepsOf(frames)).toEqual(expect.arrayContaining(AHEAD));
    expect([1, 2, 3, 4].map((page) => last(frames).table[page])).not.toContain(undefined);
  });

  it("does not judge the read-ahead at a later access, and judges it at the first access to a page read ahead", () => {
    // GIVEN
    const pool = after(startPool(), reads(1, 2, 3, 4, 5, 6, 7));

    // WHEN
    const again = run(pool, { kind: "read", page: 4 });
    const first = run(pool, { kind: "read", page: 8 });

    // THEN
    expect(stepsOf(again)).not.toContain("first-access");
    expect(stepsOf(first)).toEqual(expect.arrayContaining(["in-table:yes", "first-access", ...AHEAD]));
    expect([9, 10, 11, 12].map((page) => last(first).table[page])).not.toContain(undefined);
  });

  it("tags the blocks of the pages read ahead, each until the first access to it", () => {
    // GIVEN
    const pool = after(startPool(), reads(1, 2, 3));

    // WHEN
    const ahead = last(run(pool, { kind: "read", page: 4 }));
    const accessed = last(run(ahead, { kind: "read", page: 6 }));

    // THEN
    expect(taggedIn(pool)).toEqual([]);
    expect(pagesOf(ahead, taggedIn(ahead))).toEqual([5, 6, 7, 8]);
    expect(pagesOf(accessed, taggedIn(accessed))).toEqual([5, 7, 8]);
  });

  it("reads ahead with one miss in the unit, and not with two", () => {
    // WHEN
    const one = run(after(startPool(), reads(1, 2)), { kind: "read", page: 4 });
    const two = run(after(startPool(), reads(1)), { kind: "read", page: 4 });

    // THEN
    expect(stepsOf(one)).toContain("read-unit");
    expect(stepsOf(two)).toEqual(expect.arrayContaining(["is-missed:yes", "skip"]));
    expect(stepsOf(two)).not.toContain("read-unit");
    expect(last(two).table[5]).toBeUndefined();
  });

  it("counts a page accessed against the direction as a miss", () => {
    // GIVEN the page 3 is a miss in both, as the pool does not have it
    const ascending = after(startPool(), [...reads(1), wait, ...reads(2)]);
    const descending = after(startPool(), [...reads(2), wait, ...reads(1)]);

    // WHEN
    const along = run(ascending, { kind: "read", page: 4 });
    const against = run(descending, { kind: "read", page: 4 });

    // THEN
    expect(stepsOf(along)).toContain("read-unit");
    expect(stepsOf(against)).not.toContain("read-unit");
  });

  it("does not read ahead a unit that the data file does not have whole", () => {
    // WHEN
    const beyond = run(after(startPool(), reads(PAGES - 3, PAGES - 2, PAGES - 1)), { kind: "read", page: PAGES });
    const before = run(after(startPool(), reads(4, 3, 2)), { kind: "read", page: 1 });

    // THEN
    for (const frames of [beyond, before]) {
      expect(stepsOf(frames)).toEqual(expect.arrayContaining(["is-outside:yes", "skip"]));
      expect(stepsOf(frames)).not.toContain("read-unit");
    }
  });

  it("takes blocks from the tail of the LRU list for the pages read ahead once the free list is empty", () => {
    // GIVEN
    const pool = after(startPool(), reads(...upTo(11)));

    // WHEN
    const read = last(run(pool, { kind: "read", page: 12 }));

    // THEN
    expect(pool.free).toHaveLength(2);
    expect([12, 13, 14, 15, 16].map((page) => read.table[page])).not.toContain(undefined);
    expect(read.evictions).toBe(2);
    expect(pagesOf(pool, pool.lru.slice(-2)).map((page) => read.table[page as number])).toEqual([undefined, undefined]);
  });
});

describe("run, of a restart", () => {
  const restart: Operation = { kind: "restart" };
  const DUMPED = ["shutdown", "is-setting-2:no", "count", "write-incomplete", "rename"];

  it("writes the page IDs of a quarter of the LRU list from its head, and reads those pages back in their order", () => {
    // GIVEN
    const pool = after(startPool(), reads(...APART.slice(0, 8)));

    // WHEN
    const frames = run(pool, restart);

    // THEN
    const restarted = last(frames);
    expect(pagesOf(pool, pool.lru.slice(0, 2))).toEqual([5, 8]);
    expect(stepsOf(frames)).toEqual([
      ...DUMPED,
      "startup",
      "can-open-file:yes",
      "is-file-readable:yes",
      "read-file",
      "sort",
      "is-space-open:yes",
      "is-in-pool:no",
      "read-page",
      "is-space-open:yes",
      "is-in-pool:no",
      "read-page",
    ]);
    expect(restarted.dump).toEqual({ pages: [5, 8], isIncomplete: false });
    expect(pagesOf(restarted, restarted.lru)).toEqual([8, 5]);
    expect(Object.keys(restarted.table).map(Number)).toEqual([5, 8]);
    expect(restarted.free).toHaveLength(BLOCKS - 2);
    expect(frames.at(-1)?.result).toBe("ページ 5、8 を読み戻した");
  });

  it("writes one page ID when the quarter of the LRU list is less than a page", () => {
    // GIVEN
    const pool = after(startPool(), reads(2, 3, 5));

    // WHEN
    const restarted = last(run(pool, restart));

    // THEN
    expect(restarted.dump?.pages).toEqual([5]);
    expect(pagesOf(restarted, restarted.lru)).toEqual([5]);
  });

  it("writes a file without a line for a pool without a page, and reads nothing back", () => {
    // WHEN
    const frames = run(startPool(), restart);

    // THEN
    expect(stepsOf(frames)).toEqual([...DUMPED, "startup", "can-open-file:yes", "is-file-readable:yes", "read-file"]);
    expect(last(frames).dump).toEqual({ pages: [], isIncomplete: false });
    expect(last(frames).lru).toEqual([]);
    expect(frames.at(-1)?.result).toBe("読み戻すページは無かった");
  });

  it("has the file under its other name until it is written whole", () => {
    // WHEN
    const frames = run(after(startPool(), reads(1)), restart);

    // THEN
    const written = frames.find(({ path }) => path.some(({ step }) => step === "write-incomplete"));
    expect(written?.pool.dump).toEqual({ pages: [1], isIncomplete: true });
  });

  it("writes the dirty pages before the pool goes, and keeps the files and the clock", () => {
    // GIVEN
    const pool = after(startPool(), [...modifies(1, 2), wait]);

    // WHEN
    const frames = run(pool, restart);

    // THEN
    const restarted = last(frames);
    expect(rulesOf(frames.slice(0, 1))).toEqual(["flush-at-shutdown"]);
    expect(restarted.disk).toEqual({ 1: blockOf(pool, pool.table[1]).newestLsn, 2: pool.lsn });
    expect(restarted.redoSynced).toBe(pool.lsn);
    expect(restarted.lsn).toBe(pool.lsn);
    expect(restarted.clock).toBe(pool.clock);
    expect(restarted.flush).toEqual([]);
  });

  it("starts with blocks that were not accessed, and without an eviction counted", () => {
    // GIVEN
    const pool = after(full, reads(ABSENT));

    // WHEN
    const restarted = last(run(pool, restart));

    // THEN
    expect(pool.evictions).toBe(1);
    expect(restarted.evictions).toBe(0);
    expect(restarted.blocks.filter(({ accessedAt }) => accessedAt !== undefined)).toEqual([]);
    expect(restarted.blocks.filter(({ page }) => page !== undefined)).toHaveLength(3);
  });

  it("does not tag the blocks of the pages read back as read ahead, though no thread has accessed them", () => {
    // GIVEN the pages at the head of the LRU list were read ahead
    const pool = after(startPool(), reads(1, 2, 3, 4));
    const dumped = pagesOf(pool, pool.lru.slice(0, 2));

    // WHEN
    const restarted = last(run(pool, restart));

    // THEN
    expect(pagesOf(pool, taggedIn(pool))).toEqual(expect.arrayContaining(dumped));
    expect(pagesOf(restarted, restarted.lru).toSorted()).toEqual(dumped.toSorted());
    expect(restarted.blocks.filter(({ accessedAt }) => accessedAt !== undefined)).toEqual([]);
    expect(taggedIn(restarted)).toEqual([]);
  });

  it("says at the end of the reading back that the page IDs were too few for a check for other work", () => {
    // GIVEN a full pool, whose dump file gets the most page IDs

    // WHEN
    const frames = run(full, restart);

    // THEN
    const restored = last(frames).lru.length;
    expect(restored).toBe(3);
    expect(restored).toBeLessThan(IO_CAPACITY);
    expect(rulesOf(frames.slice(-1))).toEqual(["restore-pace"]);
    expect(frames.at(-1)?.note).toContain(
      `処理したページ ID は ${restored} 個で、I/O 容量の ${IO_CAPACITY} 個に届かない`,
    );
  });
});

describe("run, with another thread", () => {
  const behind = (page: number): Operation => ({ kind: "read", page, other: "registers" });
  const written: Operation = { kind: "clean", other: "reads" };

  it("has a thread that finds its page registered meanwhile give its block back and wait for the read of the other thread", () => {
    // GIVEN a pool without the page 9, whose free list has a block for each of the two threads
    const pool = after(startPool(), reads(2));
    const [mine, theirs] = pool.free;

    // WHEN
    const frames = run(pool, behind(9));

    // THEN the other thread registers the page while this thread has a block ready
    const registered = frames.find(({ isByOther }) => isByOther) as Frame;
    expect(registered.pool.ready).toBe(mine);
    expect(registered.pool.table[9]).toBe(theirs);
    // THEN this thread gives its block back before it pins the block that is being read
    const waiting = frames.find((frame) => rulesOf([frame]).includes("wait-for-read")) as Frame;
    expect(waiting.pool.ready).toBeUndefined();
    expect(waiting.pool.free[0]).toBe(mine);
    // THEN it waits with a pin for the X latch of the read, and both threads then read with an S latch
    expect(statesOf(frames.slice(frames.indexOf(registered)), theirs)).toEqual([
      "read/X/0",
      "read/X/1",
      "none/undefined/1",
      "none/S/1",
      "none/S/2",
      "none/S/1",
      "none/undefined/0",
    ]);
    expect(frames.filter(({ isByOther }) => isByOther)).toHaveLength(4);
    expect(rulesOf(frames)).toEqual(expect.arrayContaining(["lookup-before-register", "registered-meanwhile"]));
    // THEN the two threads pass between them the steps of a read of the page by one thread
    expect(stepsOf(frames)).toEqual(stepsOf(run(pool, { kind: "read", page: 9 })));
    expect(blockOf(last(frames), theirs).accessedAt).toBe(pool.clock);
    expect(last(frames).table[9]).toBe(theirs);
    expect(last(frames).free[0]).toBe(mine);
    expect(frames.at(-1)?.result).toBe(`ブロック ${theirs} のページ 9 を読んだ`);
    expect(problemsOf(last(frames))).toEqual([]);
    expect(missingEdgesIn(bufferFlows, frames)).toEqual([]);
  });

  it("has no other thread register a page that the pool has, or that leaves no free block for one of the two threads", () => {
    // GIVEN pools with two free blocks, with one, and with none
    const two = after(startPool(), reads(...APART.slice(0, BLOCKS - 2)));
    const one = after(startPool(), reads(...APART.slice(0, BLOCKS - 1)));

    // WHEN
    const ofTwo = run(two, behind(ABSENT));
    const ofKnown = run(two, behind(APART[0]));
    const ofOne = run(one, behind(ABSENT));
    const ofNone = run(full, behind(ABSENT));

    // THEN
    expect(two.free).toHaveLength(2);
    expect(ofTwo).not.toEqual([]);
    expect([ofKnown, ofOne, ofNone]).toEqual([[], [], []]);
  });

  it("holds the X latch of a block for as long as a page is read into it, for a request and for a read-ahead", () => {
    // GIVEN a pool whose next read of the page 4 reads the unit after it ahead
    const pool = after(startPool(), reads(1, 2, 3));

    // WHEN
    const frames = run(pool, { kind: "read", page: 4 });

    // THEN
    const read = frames.flatMap(({ pool: shown }) => shown.blocks.filter(({ io }) => io === "read"));
    expect(new Set(read.map(({ page }) => page))).toEqual(new Set([4, 5, 6, 7, 8]));
    expect(read.filter(({ latch }) => latch !== "X")).toEqual([]);
    expect(readLatchProblemsIn(pool, frames)).toEqual([]);
    const requested = frames.filter(({ path }) => path.some(({ flow }) => flow === "request-page"));
    const ahead = frames.filter(({ path }) => path.some(({ flow }) => flow === "read-ahead"));
    expect(rulesOf(requested)).toContain("read-latch");
    expect(rulesOf(ahead)).toContain("read-latch");
  });

  it("leaves in the LRU list a block that another thread pinned while the page cleaner wrote its page from the tail", () => {
    // GIVEN a dirty page within the depth from the tail of the LRU list of a full pool
    const [page] = pagesOf(settled, settled.lru.slice(-2)) as number[];
    const pool = after(settled, modifies(1, 2, 3, page));
    const id = pool.table[page];

    // WHEN
    const alone = run(pool, { kind: "clean" });
    const frames = run(pool, written);

    // THEN the round alone frees the block, and names the rule of the freed block alone
    expect(last(alone).free).toContain(id);
    const freed = alone.find((frame) => stepsOf([frame]).includes("to-free")) as Frame;
    expect(rulesOf([freed])).toEqual(["free-removes-from-table"]);
    expect(freed.text).toBeUndefined();
    // THEN the other thread pins the block while it is written, and the block stays with its clean page
    const others = frames.filter(({ isByOther }) => isByOther);
    const [entered, left] = [others[0], others.at(-1) as Frame];
    expect(statesOf(frames.slice(frames.indexOf(entered)), id)).toEqual([
      "write/SX/1",
      "none/SX/1",
      "none/S/1",
      "none/undefined/0",
    ]);
    const kept = frames.find((frame) => rulesOf([frame]).includes("stay-in-lru-if-pinned")) as Frame;
    expect(stepsOf([kept])).toEqual(["is-lru:yes", "to-free"]);
    expect(rulesOf([kept])).toEqual(["stay-in-lru-if-pinned"]);
    expect(kept.text).toBe(`Pin が増えたブロック ${id} を、フリーリストへ戻さず LRU リストに残す`);
    expect(kept.note).toContain(`ブロック ${id} は書き出しの間に別のスレッドが Pin を増やしたので、戻さずに`);
    expect(kept.pool.lru).toContain(id);
    // THEN the read moves the block of the Old Sublist to the head, as an access of a thread does
    expect(isOld(entered.pool, id)).toBe(true);
    expect(stepsOf(others)).toEqual(["in-table:yes", "pin-latch", "is-evicted:yes", "is-old:yes", "promote"]);
    expect(last(frames).lru[0]).toBe(id);
    // THEN the next round sees the read as work of the server, which the round alone does not leave
    expect(stepsOf(run(last(frames), { kind: "clean" }))).toContain("is-active:yes");
    expect(stepsOf(run(last(alone), { kind: "clean" }))).toContain("is-active:no");
    expect(frames.indexOf(left)).toBeGreaterThan(frames.indexOf(kept));
    expect(last(frames).table[page]).toBe(id);
    expect(last(frames).flush).not.toContain(id);
    expect(last(frames).disk[page]).toBe(blockOf(pool, id).newestLsn);
    // THEN the rest of the round is that of the round alone
    expect(last(frames).lru.filter((one) => one !== id)).toEqual(last(alone).lru);
    expect(frames.at(-1)?.result).toBe(alone.at(-1)?.result);
    expect(problemsOf(last(frames))).toEqual([]);
    expect(latchProblemsIn(pool, frames)).toEqual([]);
    expect(missingEdgesIn(bufferFlows, frames)).toEqual([]);
  });

  it("gives back to the free list the other block of a batch whose first block another thread pinned", () => {
    // GIVEN two dirty pages within the depth from the tail of the LRU list of a full pool
    const [freedPage, keptPage] = pagesOf(settled, settled.lru.slice(-3, -1)) as number[];
    const pool = after(settled, modifies(freedPage, keptPage));
    const [freed, kept] = [pool.table[freedPage], pool.table[keptPage]];

    // WHEN
    const frames = run(pool, written);

    // THEN the step that gives the blocks back names both blocks and both rules
    const given = frames.find((frame) => stepsOf([frame]).includes("to-free")) as Frame;
    expect(given.text).toBe(`Pin が増えたブロック ${kept} を LRU リストに残し、ブロック ${freed} をフリーリストへ戻す`);
    expect(given.note).toContain(`ブロック ${freed} からページ ${freedPage} を外し`);
    expect(rulesOf([given])).toEqual(["free-removes-from-table", "stay-in-lru-if-pinned"]);
    expect(given.pool.free).toContain(freed);
    expect(given.pool.table[freedPage]).toBeUndefined();
    expect(given.pool.lru).toContain(kept);
    expect(last(frames).table[keptPage]).toBe(kept);
    expect(problemsOf(last(frames))).toEqual([]);
    expect(latchProblemsIn(pool, frames)).toEqual([]);
  });

  it("has no other thread read a written page in a round that writes no page from the tail of the LRU list", () => {
    // GIVEN a pool without a page, a full pool whose tail is clean, and one whose dirty pages are out of the depth from the tail
    const apart = after(settled, modifies(1, 2, 3));

    // WHEN
    const ofEmpty = run(startPool(), written);
    const ofClean = run(full, written);
    const ofApart = run(apart, written);

    // THEN
    expect([ofEmpty, ofClean, ofApart]).toEqual([[], [], []]);
    expect(run(full, { kind: "clean" })).not.toEqual([]);
    // THEN the round alone of the last pool writes its pages, all from the flush list
    const alone = run(apart, { kind: "clean" });
    expect(Object.keys(last(alone).disk).map(Number)).toEqual([1, 2, 3]);
    expect(stepsOf(alone)).not.toContain("to-free");
  });
});

const alone = [
  {
    weight: 16,
    arbitrary: fc.record({ kind: fc.constant("read" as const), page: fc.integer({ min: 1, max: PAGES }) }),
  },
  {
    weight: 16,
    arbitrary: fc.record({ kind: fc.constant("modify" as const), page: fc.integer({ min: 1, max: PAGES }) }),
  },
  { weight: 4, arbitrary: fc.constant({ kind: "clean" as const }) },
  { weight: 4, arbitrary: fc.constant({ kind: "wake" as const }) },
  { weight: 4, arbitrary: fc.constant({ kind: "wait" as const }) },
  // A restart empties the pool, so with more of them the pool seldom fills up
  { weight: 1, arbitrary: fc.constant({ kind: "restart" as const }) },
];
// By the default size the lists have 10 operations at most
const LENGTH = { maxLength: 60, size: "max" } as const;
const operations = fc.array(fc.oneof(...alone), LENGTH);
/** The operations with those that another thread takes part in. An operation that cannot run on its pool leaves no frame. */
const withOthers: fc.Arbitrary<Operation[]> = fc.array(
  fc.oneof(
    ...alone,
    {
      weight: 8,
      arbitrary: fc.record({
        kind: fc.constant("read" as const),
        page: fc.integer({ min: 1, max: PAGES }),
        other: fc.constant("registers" as const),
      }),
    },
    { weight: 8, arbitrary: fc.constant({ kind: "clean" as const, other: "reads" as const }) },
  ),
  LENGTH,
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
  if (pool.dump?.isIncomplete === true) problems.push("the dump file is left under its other name");
  return problems;
}

/**
 * The steps that break the order of the SX latch of a block that is written: taken before the block is marked as being
 * written, or after that in a write from the flush list, and released only once the block is clean and out of the flush list.
 * The mark goes away in the step that takes the block out of the flush list.
 */
function latchProblemsIn(pool: Pool, frames: readonly Frame[]): string[] {
  const isOfFlushList = ({ path }: Frame) =>
    path.some(({ flow, step }) => flow === "cleaner-round" && (step === "flush-list" || step === "idle-flush"));
  const start = frames.findIndex(isOfFlushList);
  return frames.flatMap(({ pool: shown }, at) => {
    const before = at === 0 ? pool : frames[at - 1].pool;
    const isFromFlushList = start !== -1 && at >= start;
    return shown.blocks.flatMap((block) => {
      const was = blockOf(before, block.id);
      const problems: string[] = [];
      if (was.latch === "SX" && block.latch !== "SX" && (isDirty(was) || before.flush.includes(block.id)))
        problems.push(`step ${at}: the SX latch of the block ${block.id} is released before the block is clean`);
      if (!isFromFlushList && block.io === "write" && block.latch !== "SX")
        problems.push(`step ${at}: the block ${block.id} is marked as being written before it has the SX latch`);
      if (isFromFlushList && block.latch === "SX" && block.io !== "write" && isDirty(block))
        problems.push(`step ${at}: the block ${block.id} has the SX latch before it is marked as being written`);
      if (block.io === "write" && !shown.flush.includes(block.id))
        problems.push(`step ${at}: the block ${block.id} is out of the flush list but still marked as being written`);
      return problems;
    });
  });
}

/**
 * The steps that release the X latch of a block before the block has the LSN of the change and is in the flush list.
 * The X latch of a block that is being read is that of the read, and not of a change.
 */
function earlyReleasesIn(pool: Pool, frames: readonly Frame[]): string[] {
  return frames.flatMap(({ pool: shown }, at) => {
    const before = at === 0 ? pool : frames[at - 1].pool;
    return shown.blocks
      .filter(({ id }) => blockOf(before, id).io !== "read")
      .filter(({ id, latch }) => blockOf(before, id).latch === "X" && latch !== "X")
      .filter(({ id, newestLsn }) => newestLsn !== shown.lsn || !shown.flush.includes(id))
      .map(({ id }) => `step ${at}: the X latch of the block ${id} is released before the change is recorded`);
  });
}

/** The steps in which a block that is being read has no X latch, or a block still has the X latch of a read that ended. */
function readLatchProblemsIn(pool: Pool, frames: readonly Frame[]): string[] {
  return frames.flatMap(({ pool: shown }, at) => {
    const before = at === 0 ? pool : frames[at - 1].pool;
    return shown.blocks.flatMap(({ id, io, latch }) => {
      if (io === "read") return latch === "X" ? [] : [`step ${at}: the block ${id} is read without the X latch`];
      const isEnded = blockOf(before, id).io === "read";
      return isEnded && latch === "X" ? [`step ${at}: the block ${id} keeps the X latch after its read`] : [];
    });
  });
}

/** The pairs of the I/O state, the latch and the pins that the block has in the frames, without the repeats. */
function statesOf(frames: readonly Frame[], id: number): string[] {
  const states = frames.map(({ pool }) => blockOf(pool, id)).map((block) => `${block.io}/${block.latch}/${block.pins}`);
  return states.filter((state, at) => state !== states[at - 1]);
}

/** The steps that replace the copies in a doublewrite file whose data file is not synced since the copies before. */
function overwrittenIn(pool: Pool, frames: readonly Frame[]): string[] {
  return frames.flatMap(({ pool: shown }, at) => {
    const before = at === 0 ? pool : frames[at - 1].pool;
    const { unsynced: file } = before;
    if (file === undefined || shown.copies?.[file] === before.copies?.[file]) return [];
    return [`step ${at}: the copies of the file ${file} are replaced before the data file is synced`];
  });
}

/** The pages that a step wrote to the data file without a copy of the same LSN in the doublewrite files. */
function uncopiedIn(pool: Pool, frames: readonly Frame[]): number[] {
  return frames.flatMap(({ pool: written }, at) => {
    const { disk } = at === 0 ? pool : frames[at - 1].pool;
    const pages = Object.keys(written.disk).map(Number);
    const copies = Object.values(written.copies ?? {}).flat();
    return pages
      .filter((page) => written.disk[page] !== disk[page])
      .filter((page) => !copies.some((copy) => copy.page === page && copy.lsn === written.disk[page]));
  });
}

/**
 * The blocks that each frame is to tag: those a step of the read-ahead read a page into, while they have that page
 * and no time of a first access. `ahead` has the page of each such block, from the operations before as well.
 */
function untouchedAheadIn(ahead: Map<number, number | undefined>, frames: readonly Frame[]): number[][] {
  return frames.map(({ pool, path, focus }) => {
    const isRead = path.some(({ flow, step }) => flow === "read-ahead" && step === "read-unit");
    if (isRead) for (const id of focus?.blocks ?? []) ahead.set(id, blockOf(pool, id).page);
    for (const [id, page] of ahead) if (blockOf(pool, id).page !== page) ahead.delete(id);
    const untouched = [...ahead.keys()].filter((id) => blockOf(pool, id).accessedAt === undefined);
    return untouched.toSorted((one, other) => one - other);
  });
}

/** The pages that the rules have a round with a target of `flush-target` ask for, from the lengths of the lists before it. */
function askedByRules({ flush, lru, free }: Pool): number {
  const rate = (flush.length * 100) / (lru.length + free.length + 1);
  // The 10% and the 90% of the rule itself, which the simulation does not make smaller
  const ratio = rate < 10 ? 0 : Math.floor((rate * 100) / (90 + 1));
  // The simulation takes the average speed and the estimate from the LSN as 0, so no target gets to the cap
  const target = Math.min(Math.floor(Math.floor((IO_CAPACITY * ratio) / 100) / 3), IO_CAPACITY_MAX);
  return target === 0 ? 0 : target + 1;
}

/** The LRU list that the rules of its tail leave after a round, in which a block that is written counts as free only later. */
function keptByRules(pool: Pool): number[] {
  const taken: number[] = [];
  let freed = 0;
  for (const id of pool.lru.slice(-CLEANER_DEPTH).toReversed()) {
    // With 14 blocks, the free list always gets to its length before the LRU list gets down to its own
    if (pool.free.length + freed >= CLEANER_DEPTH || pool.lru.length - freed <= LRU_MIN) break;
    taken.push(id);
    if (!pool.flush.includes(id)) freed += 1;
  }
  return pool.lru.filter((id) => !taken.includes(id));
}

/** The pages that the rules of the linear read-ahead read for the first access to the page, in the pool that judges it. */
function aheadByRules(pool: Pool, page: number): number[] {
  const unitOf = (one: number) =>
    upTo(PAGES).filter((other) => Math.ceil(other / AHEAD_UNIT) === Math.ceil(one / AHEAD_UNIT));
  const unit = unitOf(page);
  const isTail = page === unit.at(-1);
  if (!isTail && page !== unit[0]) return [];
  const times = unit.map((one) => pool.blocks.find((block) => block.page === one)?.accessedAt);
  const known = times.filter((time) => time !== undefined);
  const reversed = known.filter((time, at) => at > 0 && (isTail ? time < known[at - 1] : time > known[at - 1]));
  if (times.length - known.length + reversed.length > AHEAD_MISSES) return [];
  return unitOf(isTail ? page + 1 : page - 1).filter((one) => !pool.blocks.some((block) => block.page === one));
}

/** The scenes that the random operations are to reach, by a step or a case of a rule that only the scene has. */
const SCENES: Record<string, string> = {
  "an eviction of a clean block": "request-page.scan-clean:yes",
  "a single page flush": "single-page-flush.write-page",
  "a round that a thread woke": "cleaner-round.is-timed:no",
  "a round without work of the server": "cleaner-round.idle-flush",
  "a write from the tail of the LRU list": "write-page.to-free",
  "a clean block that a round frees": "lru-scan-action rows.クリーンなブロック",
  "the first round after a start": "target-inputs exceptions.1",
  "a round without a newer LSN": "target-inputs exceptions.2",
  "a rate of dirty pages under the least": "dirty-ratio cases.1",
  "a target of 1 page or more": "request-pages",
  "a promotion from the Old Sublist": "request-page.promote",
  "a move within the New Sublist": "move-new rows.1",
  "a miss without a block": "read-ahead-misses rows.1",
  "a miss without an access": "read-ahead-misses rows.2",
  "a miss in the other direction": "read-ahead-misses rows.3",
  "a read-ahead of the unit after": "read-ahead-range rows.末尾のページ",
  "a read-ahead of the unit before": "read-ahead-range rows.先頭のページ",
  "a unit outside the data file": "read-ahead.is-outside:yes",
};

describe("run, on any pool", () => {
  it("reaches every scene in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const lists = await fc.sample(operations, { numRuns: 100, seed: 1 });

    // WHEN
    const passed = new Set<string>();
    for (const list of lists) {
      let pool = startPool();
      for (const operation of list) {
        const frames = run(pool, operation);
        pool = last(frames);
        for (const { path, rules = [] } of frames) {
          for (const { flow, step, answer } of path) passed.add(`${flow}.${step}${answer ? `:${answer}` : ""}`);
          for (const { rule, part } of rules) passed.add(part === undefined ? rule : `${rule} ${part}`);
        }
      }
    }

    // THEN
    expect(Object.keys(SCENES).filter((scene) => !passed.has(SCENES[scene]))).toEqual([]);
  });

  it("writes as many pages from the flush list as the rules of the target ask for", async () => {
    await fc.assert(
      fc.property(operations, (list) => {
        let pool = startPool();
        let decidedAt: number | undefined;
        for (const operation of list) {
          // WHEN
          const frames = run(pool, operation);
          const before = pool;
          pool = last(frames);

          // THEN
          if (operation.kind === "restart") decidedAt = undefined;
          if (operation.kind !== "clean" || !before.isActive) continue;
          const hasTarget = decidedAt !== undefined && decidedAt !== before.lsn;
          decidedAt = before.lsn;
          const left = frames.find(({ path }) => path.some(({ step }) => step === "flush-list"))?.pool.flush ?? [];
          expect(pool.flush).toEqual(left.slice(0, Math.max(0, left.length - (hasTarget ? askedByRules(before) : 0))));
        }
      }),
    );
  });

  it("frees as many blocks from the tail of the LRU list as its rules say in a round with work of the server", async () => {
    await fc.assert(
      fc.property(operations, (list) => {
        let pool = startPool();
        for (const operation of list) {
          // WHEN
          const frames = run(pool, operation);
          const before = pool;
          pool = last(frames);

          // THEN
          if (stepsOf(frames).includes("scan-lru")) expect(pool.lru).toEqual(keptByRules(before));
        }
      }),
    );
  });

  it("reads ahead the pages that the rules of the linear read-ahead name, and no others", async () => {
    await fc.assert(
      fc.property(operations, (list) => {
        let pool = startPool();
        for (const operation of list) {
          // WHEN
          const frames = run(pool, operation);
          const before = pool;
          pool = last(frames);

          // THEN
          if (operation.kind !== "read" && operation.kind !== "modify") continue;
          const isFirst = before.blocks.find(({ page }) => page === operation.page)?.accessedAt === undefined;
          const start = frames.findIndex(({ path }) => path.some(({ flow }) => flow === "read-ahead"));
          expect(start !== -1).toBe(isFirst);
          const read = frames.slice(start).flatMap(({ path, focus }) => {
            const isUnit = path.some(({ flow, step }) => flow === "read-ahead" && step === "read-unit");
            return isUnit && focus?.blocks !== undefined ? (focus.pages ?? []) : [];
          });
          expect(isFirst ? read : []).toEqual(isFirst ? aheadByRules(frames[start].pool, operation.page) : []);
        }
      }),
    );
  });

  it("tags a block only while the read-ahead has read its page in and no thread has accessed it", async () => {
    await fc.assert(
      fc.property(operations, (list) => {
        let pool = startPool();
        const ahead = new Map<number, number | undefined>();
        // GIVEN pages read ahead before the operations, which seldom read a unit in order by themselves
        for (const operation of [...reads(1, 2, 3, 4), ...list]) {
          // WHEN
          const frames = run(pool, operation);
          pool = last(frames);

          // THEN
          expect(frames.map((frame) => taggedIn(frame.pool))).toEqual(untouchedAheadIn(ahead, frames));
        }
      }),
    );
  });

  it("writes no page from the flush list in a round that is the first after a start to decide the pages to write, or that finds the LSN where the round before left it", async () => {
    await fc.assert(
      fc.property(operations, (list) => {
        let pool = startPool();
        let decidedAt: number | undefined;
        // GIVEN dirty pages enough for a target of 1 page or more, and a round of each of the two kinds, before the operations
        const rounds: Operation[] = [{ kind: "clean" }, ...reads(1), { kind: "clean" }];
        for (const operation of [...modifies(1, 2, 3, 5, 6, 7, 8, 9), ...rounds, ...list]) {
          // WHEN
          const frames = run(pool, operation);
          const before = pool;
          pool = last(frames);

          // THEN
          if (operation.kind === "restart") decidedAt = undefined;
          if (operation.kind !== "clean" || !before.isActive) continue;
          const hasNoTarget = decidedAt === undefined || decidedAt === before.lsn;
          decidedAt = before.lsn;
          const start = frames.findIndex(({ path }) => path.some(({ step }) => step === "flush-list"));
          const written = stepsOf(frames.slice(start)).filter((step) => step === "write-data");
          if (hasNoTarget) expect(written).toEqual([]);
          expect(pool.targetLsn).toBe(decidedAt);
        }
      }),
    );
  });

  it("takes the SX latch of a written block in the order of its write, and releases it only from a clean block", async () => {
    await fc.assert(
      fc.property(operations, (list) => {
        let pool = startPool();
        // GIVEN dirty pages before the operations, for a round of the page cleaner to write from the flush list
        for (const operation of [...modifies(1, 2, 3), ...list]) {
          // WHEN
          const frames = run(pool, operation);
          const before = pool;
          pool = last(frames);

          // THEN
          expect(latchProblemsIn(before, frames)).toEqual([]);
        }
      }),
    );
  });

  it("releases the X latch of a changed block only once the block has the LSN of the change and is in the flush list", async () => {
    await fc.assert(
      fc.property(operations, (list) => {
        let pool = startPool();
        // GIVEN a change of a clean page and one of a dirty page before the operations
        for (const operation of [...modifies(1, 1), ...list]) {
          // WHEN
          const frames = run(pool, operation);
          const before = pool;
          pool = last(frames);

          // THEN
          expect(earlyReleasesIn(before, frames)).toEqual([]);
        }
      }),
    );
  });

  it("replaces the copies in a doublewrite file only after the data file is synced, and ends an operation with every data file synced", async () => {
    await fc.assert(
      fc.property(operations, (list) => {
        let pool = startPool();
        for (const operation of list) {
          // WHEN
          const frames = run(pool, operation);
          const before = pool;
          pool = last(frames);

          // THEN
          expect(overwrittenIn(before, frames)).toEqual([]);
          expect(pool.unsynced).toBeUndefined();
        }
      }),
    );
  });

  it("keeps the shape of the pool, follows the flows of the model, and names rules the model has", async () => {
    await fc.assert(
      fc.property(operations, (list) => {
        let pool = startPool();
        for (const operation of list) {
          // WHEN
          const frames = run(pool, operation);
          const before = pool;
          pool = last(frames);

          // THEN
          expect(problemsOf(pool)).toEqual([]);
          expect(wrongMidpointNotesIn(before, frames)).toEqual([]);
          expect(missingEdgesIn(bufferFlows, frames)).toEqual([]);
          // The shutdown writes its batches in one step, which leaves the copies of the last batch alone
          if (operation.kind !== "restart") expect(uncopiedIn(before, frames)).toEqual([]);
          const batches = frames.flatMap(({ pool: shown }) => Object.values(shown.copies ?? {}));
          expect(batches.filter((copies) => copies.length > BATCH_PAGES)).toEqual([]);
          const refs = frames.flatMap(({ rules = [] }) => rules);
          expect(refs.filter((ref) => !isInRules(bufferRules, ref) || ruleTitle(ref.rule) === "")).toEqual([]);
        }
      }),
    );
  });

  it("holds the X latch of a block for as long as a page is read into it", async () => {
    await fc.assert(
      fc.property(withOthers, (list) => {
        let pool = startPool();
        for (const operation of list) {
          // WHEN
          const frames = run(pool, operation);

          // THEN
          expect(readLatchProblemsIn(pool, frames)).toEqual([]);
          pool = frames.at(-1)?.pool ?? pool;
        }
      }),
    );
  });

  it("reaches the scenes of another thread in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const lists = await fc.sample(withOthers, { numRuns: 100, seed: 1 });

    // WHEN
    const reached = lists.flatMap((list) => {
      let pool = startPool();
      return list.flatMap((operation) => {
        const frames = run(pool, operation);
        pool = frames.at(-1)?.pool ?? pool;
        return rulesOf(frames);
      });
    });

    // THEN
    expect(reached).toEqual(expect.arrayContaining(["registered-meanwhile", "stay-in-lru-if-pinned"]));
  });

  it("keeps the shape of the pool, the order of the latches and the flows of the model with another thread in an operation", async () => {
    await fc.assert(
      fc.property(withOthers, (list) => {
        let pool = startPool();
        // GIVEN dirty pages before the operations, for a round of the page cleaner to write
        for (const operation of [...modifies(1, 2, 3), ...list]) {
          // WHEN
          const frames = run(pool, operation);
          const before = pool;
          pool = frames.at(-1)?.pool ?? pool;

          // THEN
          expect(problemsOf(pool)).toEqual([]);
          expect(latchProblemsIn(before, frames)).toEqual([]);
          expect(earlyReleasesIn(before, frames)).toEqual([]);
          expect(overwrittenIn(before, frames)).toEqual([]);
          expect(wrongMidpointNotesIn(before, frames)).toEqual([]);
          expect(missingEdgesIn(bufferFlows, frames)).toEqual([]);
          if (operation.kind !== "restart") expect(uncopiedIn(before, frames)).toEqual([]);
          const refs = frames.flatMap(({ rules = [] }) => rules);
          expect(refs.filter((ref) => !isInRules(bufferRules, ref) || ruleTitle(ref.rule) === "")).toEqual([]);
          // A block that another thread pinned is in the LRU list for as long as it has the pin
          const pinned = frames.flatMap(({ pool: shown }) =>
            shown.blocks.filter(({ pins }) => pins > 0).map(({ id }) => [shown, id] as const),
          );
          expect(pinned.filter(([shown, id]) => !shown.lru.includes(id))).toEqual([]);
        }
      }),
    );
  });
});
