import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, rules } from "../model-text";
import { ruleTitle } from "../rule-title";
import { candidateOf, dirtyPages, isWaiting, type Space, startSpace } from "../space";
import { after, canRun, type Operation, run } from "./run";
import type { Frame } from "./trace";

const times = (count: number, operation: Operation): Operation[] => Array.from({ length: count }, () => operation);
const last = (frames: readonly Frame[]): Space => frames.at(-1)?.space as Space;
const stepsOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ path }) => path.map(({ step, answer }) => (answer === undefined ? step : `${step}:${answer}`)));
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ rules: refs = [] }) => refs.map(({ rule }) => rule));

const FIRST = 8204;
const PAGE = 16384;
const MIB = 1024 * 1024;
/** The values of the example in the specification, which the test of the bounds compares with those of the page. */
const [SYNC, AGGRESSIVE, MARGIN, FREE_CHECK] = [87086592, 89989632, 5474908, 87417344];
const FILE_LSN = 3276800 - 2048;

/** The number that the first note to match the pattern says. */
function numberIn(frames: readonly Frame[], pattern: RegExp): number | undefined {
  const found = frames.map(({ note = "" }) => pattern.exec(note)?.[1]).find((one) => one !== undefined);
  return found === undefined ? undefined : Number(found);
}

/** The rounds of the page cleaner until one is not of the sync flush. */
function roundsUntilCalm(space: Space): { rounds: number; space: Space } {
  let now = space;
  for (let rounds = 1; rounds <= 100; rounds += 1) {
    now = after(now, ["cleaner"]);
    if (!now.cleaner.isSyncing) return { rounds, space: now };
  }
  throw new Error("the sync flush does not end");
}

describe("run", () => {
  it("leaves the checkpoint where it is while no page is written", () => {
    // GIVEN
    const space = after(startSpace(), [...times(3, "change"), "checkpointer"]);

    // WHEN
    const frames = run(space, "checkpointer");

    // THEN
    expect(stepsOf(frames)).toEqual(["start", "low-space:no", "compute-candidate", "should-write:no"]);
    expect(last(frames).checkpoint.lsn).toBe(FIRST);
  });

  it("moves the checkpoint to the current LSN once the flush list is empty", () => {
    // GIVEN
    const space = after(startSpace(), [...times(5, "change"), ...times(3, "cleaner"), "checkpointer"]);

    // WHEN
    const frames = run(space, "checkpointer");

    // THEN
    expect(dirtyPages(space)).toBe(0);
    expect(last(frames).checkpoint).toEqual({ lsn: FIRST + 40 * MIB, at: 5, block: 3 });
  });

  it("keeps the candidate calculated while the flush list was empty, when a change after it makes the list longer", () => {
    // GIVEN a round of the page cleaner that finds the flush list empty, and a change after it
    const emptied = after(startSpace(), ["change", ...times(3, "cleaner")]);
    const space = after(emptied, ["change", ...times(6, "checkpointer")]);

    // WHEN
    const frames = run(space, "checkpointer");

    // THEN the tail is the LSN of the first change after it, and 2 MiB before the tail is smaller
    expect(dirtyPages(emptied)).toBe(0);
    expect(space.tail).toBe(FIRST + 8 * MIB);
    expect(last(frames).candidate).toBe(FIRST + 8 * MIB);
  });

  it("counts the work of the server from the last round that waited a second, not from a round that was woken", () => {
    // GIVEN a round that a waiting thread woke, after which nothing changes
    const woken = after(startSpace(), [...times(11, "change"), "checkpointer"]);

    // WHEN
    const [first, second] = [run(woken, "checkpointer"), run(after(woken, ["checkpointer"]), "checkpointer")];

    // THEN the round after it still finds the changes before it, and the next one finds none
    expect(stepsOf(first)).toEqual(["start"]);
    expect(stepsOf(second)).toContain("compute-candidate");
  });

  it("makes the 11th change wait when no page is written, and wakes the checkpointer", () => {
    // GIVEN
    const space = after(startSpace(), times(10, "change"));

    // WHEN
    const waiting = last(run(space, "change"));

    // THEN
    expect([isWaiting(space), isWaiting(waiting)]).toEqual([false, true]);
    expect(waiting.checkpointer.isWoken).toBe(true);
    expect(run(waiting, "change")).toEqual([]);
  });

  it("calculates the target from the two averages, the redo log and the dirty pages", () => {
    // GIVEN 40 MiB of redo log, with 2560 dirty pages
    const space = after(startSpace(), times(5, "change"));

    // WHEN
    const frames = run(space, "cleaner");

    // THEN f = 41943040 × 100 / 75805696, so that the percent for the redo log is 109, and 2560 / 3 = 853 pages
    const notes = frames.map(({ note }) => note).join("\n");
    expect(notes).toContain("LSN の平均は (0 + 41943040 ÷ 1) ÷ 2 = 20971520");
    expect(notes).toContain("redo ログの量による割合は式から 109");
    expect(notes).toContain("8192 ブロックのうち 2560 ページで 31.2%。ダーティーページ率による割合は 34");
    expect(notes).toContain("(1000 × 109 ÷ 100 + 0 + 853) ÷ 3 = 647 ページ");
    expect(dirtyPages(space) - dirtyPages(last(frames))).toBe(648);
  });

  it("counts the pages of the round before in the average of the next one", () => {
    // GIVEN a round that wrote 648 pages
    const space = after(startSpace(), [...times(5, "change"), "cleaner", "change"]);

    // WHEN
    const notes = run(space, "cleaner").map(({ note }) => note);

    // THEN
    expect(notes.join("\n")).toContain("書き出し速度の平均は (648 ÷ 1 + 0) ÷ 2 = 324");
    expect(notes.join("\n")).toContain("LSN の平均は (20971520 + 8388608 ÷ 1) ÷ 2 = 14680064");
  });

  it("does not write for the redo log under the floor of the age", () => {
    // GIVEN 8 MiB of redo log, under the floor of 8741734
    const space = after(startSpace(), ["change"]);

    // WHEN
    const frames = run(space, "cleaner");

    // THEN the target is the estimate alone, 512 / 3 = 170 pages, of which (0 + 0 + 170) / 3 = 56, and one more is asked for
    expect(rulesOf(frames)).toContain("redo-ratio-zero");
    expect(rulesOf(frames)).not.toContain("redo-ratio");
    expect(rulesOf(frames)).toContain("request-pages");
    expect(dirtyPages(space) - dirtyPages(last(frames))).toBe(57);
  });

  it("takes the pages up to the limit as the target of the sync flush, and never less than the I/O capacity", () => {
    // GIVEN 80 MiB of redo log, and then a round of the sync flush and one more change
    const few = after(startSpace(), times(10, "change"));
    const many = after(few, ["cleaner", "change"]);

    // WHEN
    const [first, second] = [run(few, "cleaner"), run(many, "cleaner")];

    // THEN 267 pages are under the I/O capacity 1000, and 5069 pages are over twice its limit 2000
    const notesOf = (frames: readonly Frame[]) => frames.map(({ note }) => note).join("\n");
    expect(notesOf(first)).toContain("267 ページあるので、目標は 1000 ページ");
    expect(notesOf(second)).toContain("5069 ページあるので、目標は 4000 ページ");
    expect(notesOf(second)).toContain("前の更新から 1 秒たっていないので、1 秒たったものとして計算する");
    expect(dirtyPages(few) - dirtyPages(last(first))).toBe(267);
    expect(dirtyPages(many) - dirtyPages(last(second))).toBe(4001);
  });

  it("keeps the target of a round without the sync flush under the limit of the I/O capacity", () => {
    // GIVEN a round of the sync flush that wrote 4001 pages, which raises the average, and then much redo log
    const flushed = [...times(10, "change"), "cleaner", "change", "cleaner", "cleaner", "checkpointer"] as const;
    const space = after(startSpace(), [...flushed, ...times(7, "change")]);

    // WHEN
    const notes = run(space, "cleaner").map(({ note }) => note);

    // THEN the formula gives 2099 pages
    expect(notes.join("\n")).toContain("(1000 × 268 ÷ 100 + 2067 + 1550) ÷ 3 = 2000 ページ");
  });

  it("takes a change between the rounds of the sync flush as work of the server, and sets no target while the LSN is still", () => {
    // GIVEN a change after the round that waited a second, and rounds without a wait until the sync flush is over
    const changed = after(startSpace(), [...times(10, "change"), "cleaner", "change"]);
    const { space } = roundsUntilCalm(changed);

    // WHEN
    const frames = run(space, "cleaner");

    // THEN
    expect(stepsOf(frames)).toContain("is-active:yes");
    expect(frames.flatMap(({ rules: refs = [] }) => refs)).toContainEqual({
      rule: "target-inputs",
      part: "exceptions.2",
    });
    expect(last(frames).tail).toBe(space.tail);
  });

  it("writes a checkpoint within a second of the one before when the candidate is in a later file", () => {
    // GIVEN a checkpoint, a change that wakes the checkpointer again, and a round of the sync flush without a wait
    const space = after(startSpace(), [...times(11, "change"), "cleaner", "checkpointer", "change", "cleaner"]);

    // WHEN
    const frames = run(space, "checkpointer");

    // THEN
    expect(space.clock).toBe(space.checkpoint.at);
    expect(frames.flatMap(({ rules: refs = [] }) => refs)).toContainEqual({
      rule: "checkpoint-write-condition",
      part: "rows.2",
    });
    expect(last(frames).checkpoint).toEqual({ ...space.checkpoint, lsn: candidateOf(space), block: 1 });
  });

  it("ends the wait by the sync flush and the checkpoint after it", () => {
    // GIVEN
    const waiting = after(startSpace(), [...times(11, "change"), "checkpointer"]);

    // WHEN
    const sync = run(waiting, "cleaner");
    const calm = roundsUntilCalm(waiting);
    const freed = after(calm.space, times(2, "checkpointer"));

    // THEN
    expect(rulesOf(sync)).toContain("sync-flush-target");
    expect(isWaiting(calm.space)).toBe(true);
    expect(isWaiting(freed)).toBe(false);
  });

  it("starts the round after one of the sync flush without a wait, and without a target when the flush is over", () => {
    // GIVEN
    const synced = after(startSpace(), [...times(11, "change"), "checkpointer", "cleaner"]);

    // WHEN
    const frames = run(synced, "cleaner");

    // THEN
    expect(last(frames).clock).toBe(synced.clock);
    expect(stepsOf(frames)).toContain("no-target");
    expect(last(frames).tail).toBe(synced.tail);
  });

  it("starts the round that the checkpointer requested at once, and takes the next one as timed when a second passed", () => {
    // GIVEN the round of the sync flush that the checkpointer requested, and three rounds of the checkpointer after it
    const requested = after(startSpace(), [...times(11, "change"), "checkpointer"]);
    const later = after(requested, ["cleaner", ...times(3, "checkpointer")]);

    // WHEN
    const [woken, timed] = [run(requested, "cleaner"), run(later, "cleaner")];

    // THEN
    expect(rulesOf(woken)).toContain("cleaner-wake");
    expect(last(woken).clock).toBe(requested.clock);
    expect(later.clock).toBeGreaterThan(requested.clock);
    expect(last(timed).clock).toBe(later.clock);
    expect(stepsOf(timed)).not.toContain("no-target");
  });

  it("writes the pages of a server without work by the I/O capacity", () => {
    // GIVEN
    const space = after(startSpace(), [...times(5, "change"), "cleaner"]);

    // WHEN
    const frames = run(space, "cleaner");

    // THEN
    expect(stepsOf(frames)).toEqual(["wait", "is-active:no", "is-idle-timed:yes", "idle-flush"]);
    expect(dirtyPages(space) - dirtyPages(last(frames))).toBe(1000);
  });

  it("makes spare files of all the files before the checkpoint when the last spare one is used", () => {
    // GIVEN
    const { space, operation } = examples.at(-1) as (typeof examples)[number];

    // WHEN
    const frames = run(space, operation);

    // THEN
    expect(space.files).toEqual({ oldest: 0, current: 30, spares: 1 });
    expect(last(frames).files).toEqual({ oldest: 15, current: 33, spares: 13 });
  });
});

const operation = fc.oneof(
  { weight: 10, arbitrary: fc.constant<Operation>("change") },
  { weight: 3, arbitrary: fc.constant<Operation>("cleaner") },
  { weight: 2, arbitrary: fc.constant<Operation>("checkpointer") },
);
const operations = fc.array(operation, { maxLength: 100, size: "max" });

type Check = (before: Space, one: Operation, frames: Frame[]) => void;

/** Runs the check on each operation that the state before it allows. */
function runEach(list: readonly Operation[], check: Check): void {
  let space = startSpace();
  for (const one of list) {
    if (!canRun(space, one)) continue;
    const frames = run(space, one);
    check(space, one, frames);
    space = last(frames);
  }
}

async function checkEach(property: Check): Promise<void> {
  await fc.assert(
    fc.property(operations, (list) => runEach(list, property)),
    { numRuns: 1000 },
  );
}

const partsOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ rules: refs = [] }) => refs.map(({ rule, part = "" }) => `${rule}/${part}`));
const SCENES: Record<string, (...args: Parameters<Check>) => boolean> = {
  "a change waits for free space": (before, __, frames) => !isWaiting(before) && isWaiting(last(frames)),
  "a checkpoint ends the wait": (before, __, frames) => isWaiting(before) && !isWaiting(last(frames)),
  "the checkpointer is woken": (before, one) => one === "checkpointer" && before.checkpointer.isWoken,
  "the checkpointer checks nothing": (_, one, frames) => one === "checkpointer" && stepsOf(frames).length === 1,
  "the checkpointer requests a sync flush": (_, __, frames) => stepsOf(frames).includes("request-sync-flush"),
  "the flush list is empty when the checkpointer calculates the candidate": (before, __, frames) =>
    dirtyPages(before) === 0 && stepsOf(frames).includes("compute-candidate"),
  "the candidate is not larger than the checkpoint": (_, __, frames) => stepsOf(frames).includes("should-write:no"),
  "a checkpoint is written a second after the one before": (_, __, frames) =>
    partsOf(frames).includes("checkpoint-write-condition/rows.1"),
  "a checkpoint is written at once for a later file": (_, __, frames) =>
    partsOf(frames).includes("checkpoint-write-condition/rows.2"),
  "old files become spare ones": (before, __, frames) => last(frames).files.oldest > before.files.oldest,
  "the page cleaner is woken": (before, one) => one === "cleaner" && before.cleaner.isWoken,
  "a sync flush goes on for a second round": (before, __, frames) =>
    before.cleaner.isSyncing && last(frames).cleaner.isSyncing && last(frames).tail > before.tail,
  "a round of the page cleaner has no target": (_, __, frames) => stepsOf(frames).includes("no-target"),
  "the LSN is still since the last target": (_, __, frames) => partsOf(frames).includes("target-inputs/exceptions.2"),
  "the server has no work": (_, __, frames) => stepsOf(frames).includes("idle-flush"),
  "the redo log is under the floor of the age": (_, __, frames) => rulesOf(frames).includes("redo-ratio-zero"),
  "the redo log is over the floor of the age": (_, __, frames) => rulesOf(frames).includes("redo-ratio"),
};

describe("run, from any state", () => {
  it("reaches every scene in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const lists = await fc.sample(operations, { numRuns: 1000, seed: 1 });

    // WHEN
    const seen = new Set<string>();
    for (const list of lists) {
      runEach(list, (...args) => {
        for (const [name, isIn] of Object.entries(SCENES)) if (isIn(...args)) seen.add(name);
      });
    }

    // THEN
    expect(Object.keys(SCENES).filter((name) => !seen.has(name))).toEqual([]);
  });

  it("moves the current LSN by a change only, the tail by the page cleaner only, and the checkpoint by its thread only", async () => {
    await checkEach((before, one, frames) => {
      const now = last(frames);
      expect(now.lsn > before.lsn).toBe(one === "change");
      if (one !== "cleaner" && dirtyPages(before) > 0) expect(now.tail).toBe(before.tail);
      if (one !== "checkpointer") expect(now.checkpoint).toEqual(before.checkpoint);
      expect(now.tail).toBeGreaterThanOrEqual(before.tail);
      expect(now.tail).toBeLessThanOrEqual(now.lsn);
      expect(dirtyPages(now) % 1).toBe(0);
    });
  });

  it("never moves the candidate or the checkpoint back, nor past the tail of the flush list", async () => {
    await checkEach((before, one, frames) => {
      const { checkpoint, candidate, tail } = last(frames);
      expect(candidate).toBeGreaterThanOrEqual(before.candidate);
      expect(checkpoint.lsn).toBeGreaterThanOrEqual(before.checkpoint.lsn);
      expect(checkpoint.lsn).toBeLessThanOrEqual(candidate);
      expect(candidate).toBeLessThanOrEqual(tail);
      const isCalculated = one === "cleaner" || stepsOf(frames).includes("compute-candidate");
      const byTail = dirtyPages(before) === 0 ? before.lsn : before.tail - 2 * MIB;
      expect(candidate).toBe(isCalculated ? Math.max(byTail, before.candidate) : before.candidate);
      if (checkpoint.lsn > before.checkpoint.lsn) expect(checkpoint.lsn).toBe(candidate);
    });
  });

  it("starts a change only at the free limit or before it, so that the current LSN passes it by one page at most", async () => {
    await checkEach((before, one, frames) => {
      if (one !== "change") return;
      const limit = before.checkpoint.lsn + FREE_CHECK;
      const { lsn, checkpointer } = last(frames);
      expect(before.lsn).toBeLessThanOrEqual(limit);
      expect(lsn).toBeLessThanOrEqual(limit + PAGE);
      expect(rulesOf(frames).includes("free-check-wait")).toBe(lsn > limit);
      if (lsn > limit) expect(checkpointer.isWoken).toBe(true);
    });
  });

  it("keeps 32 files, which hold the redo log from the checkpoint to the current LSN", async () => {
    await checkEach((before, _, frames) => {
      for (const { space } of frames) {
        const { oldest, current, spares } = space.files;
        expect(current - oldest + 1 + spares).toBe(32);
        expect(8192 + oldest * FILE_LSN).toBeLessThanOrEqual(space.checkpoint.lsn);
      }
      const { files, lsn } = last(frames);
      expect(8192 + files.current * FILE_LSN).toBeLessThanOrEqual(lsn);
      expect(8192 + (files.current + 1) * FILE_LSN).toBeGreaterThan(lsn);
      if (files.oldest !== before.files.oldest) expect(frames.some(({ space }) => space.files.spares === 0)).toBe(true);
    });
  });

  it("checks the space in a round that was woken, that finds no change, or that is 7 seconds after the checkpoint", async () => {
    await checkEach((before, one, frames) => {
      if (one !== "checkpointer") return;
      const { isWoken, seen } = before.checkpointer;
      const now = before.clock + (isWoken ? 0 : 1);
      expect(last(frames).clock).toBe(now);
      expect(last(frames).checkpointer).toEqual({ seen: isWoken ? seen : before.lsn, isWoken: false });
      const isChecked = isWoken || seen === before.lsn || now - before.checkpoint.at >= 7;
      expect(stepsOf(frames).includes("compute-candidate")).toBe(isChecked);
    });
  });

  it("writes a checkpoint when the candidate is larger and a second passed, the file changed, or the distance is long", async () => {
    await checkEach((before, one, frames) => {
      if (one !== "checkpointer" || !stepsOf(frames).includes("compute-candidate")) return;
      const candidate = candidateOf(before);
      const { clock } = last(frames);
      const fileAt = (lsn: number) => Math.floor((lsn - 8192) / FILE_LSN);
      const isDue =
        clock - before.checkpoint.at >= 1 ||
        fileAt(candidate) > fileAt(before.checkpoint.lsn) ||
        before.lsn + MARGIN - before.checkpoint.lsn >= AGGRESSIVE;
      const isWritten = candidate > before.checkpoint.lsn && isDue;
      expect(stepsOf(frames).includes("write")).toBe(isWritten);
      expect(last(frames).checkpoint).toEqual(
        isWritten ? { lsn: candidate, at: clock, block: before.checkpoint.block === 1 ? 3 : 1 } : before.checkpoint,
      );
    });
  });

  it("writes a checkpoint within a second and within a file from the distance of the aggressive checkpoint on", () => {
    // GIVEN a state that no random list reaches: a larger candidate in the file of the checkpoint, in the same second
    const pages = Math.ceil((AGGRESSIVE - MARGIN) / PAGE);
    const start = startSpace();
    const spaceOf = (count: number): Space => ({
      ...start,
      lsn: FIRST + count * PAGE,
      tail: FIRST + 3 * MIB,
      checkpointer: { ...start.checkpointer, isWoken: true },
    });

    // WHEN
    const [under, over] = [pages - 1, pages].map((count) => run(spaceOf(count), "checkpointer"));

    // THEN
    expect(last(under).checkpoint).toEqual(start.checkpoint);
    expect(last(over).checkpoint).toEqual({ lsn: FIRST + MIB, at: 0, block: 3 });
    expect(partsOf(over)).toContain("checkpoint-write-condition/rows.3");
  });

  it("requests the sync flush and runs it by the same bound, whichever thread looks", async () => {
    await checkEach((before, one, frames) => {
      const isOver = before.lsn + MARGIN - candidateOf(before) > SYNC;
      if (one === "cleaner") expect(last(frames).cleaner.isSyncing).toBe(isOver);
      if (one !== "checkpointer" || !stepsOf(frames).includes("compute-candidate")) return;
      expect(stepsOf(frames).includes("request-sync-flush")).toBe(isOver);
    });
  });

  it("writes in a round of the sync flush no page whose first change is at the limit or after it", async () => {
    await checkEach((before, one, frames) => {
      const { tail, cleaner } = last(frames);
      if (one !== "cleaner" || !cleaner.isSyncing || tail === before.tail) return;
      const limit = before.lsn + MARGIN - SYNC + 2 * MIB + before.cleaner.lsnRate * 3;
      expect(tail - PAGE).toBeLessThan(limit);
    });
  });

  it("ends the sync flush in a finite number of rounds, after which a checkpoint ends the wait", async () => {
    await checkEach((before) => {
      if (!isWaiting(before)) return;
      const { space } = roundsUntilCalm(before);
      const isFreed = times(8, "checkpointer").some((_, at, all) => !isWaiting(after(space, all.slice(0, at + 1))));
      expect(isFreed).toBe(true);
    });
  });

  it("starts a round of the page cleaner a second later, or at once after a round or a request of the sync flush", async () => {
    await checkEach((before, one, frames) => {
      const { isSyncing, isWoken } = before.cleaner;
      if (one !== "cleaner") {
        const isRequested = stepsOf(frames).includes("request-sync-flush");
        expect(last(frames).cleaner.isWoken).toBe(isWoken || isRequested);
        return;
      }
      expect(last(frames).clock - before.clock).toBe(isSyncing || isWoken ? 0 : 1);
      expect(last(frames).cleaner.isWoken).toBe(false);
    });
  });

  it("decides no target only in a round that began less than a second after the last timed one, and is no sync flush", async () => {
    await checkEach((before, one, frames) => {
      if (one !== "cleaner") return;
      const { clock, cleaner } = last(frames);
      const isTimed = clock - before.cleaner.timedAt >= 1;
      expect(stepsOf(frames).includes("no-target")).toBe(!isTimed && !cleaner.isSyncing);
      expect(cleaner.timedAt).toBe(isTimed ? clock : before.cleaner.timedAt);
      if (!stepsOf(frames).includes("is-active:no")) return;
      expect([isTimed, before.lsn]).toEqual([true, before.cleaner.seen]);
    });
  });

  it("keeps the target within the bounds of the I/O capacity, and writes the pages asked for unless the limit or the list ends first", async () => {
    await checkEach((before, one, frames) => {
      if (one !== "cleaner") return;
      const { tail, lsn, cleaner } = last(frames);
      const written = (tail - before.tail) / PAGE;
      if (stepsOf(frames).includes("idle-flush")) {
        expect(written).toBe(Math.min(1000, dirtyPages(before)));
        return;
      }
      const target = numberIn(frames, /(?:目標は|÷ 3 =) (\d+) ページ \(I\/O/);
      if (target === undefined) {
        expect(written).toBe(0);
        return;
      }
      expect(target).toBeLessThanOrEqual(cleaner.isSyncing ? 4000 : 2000);
      if (cleaner.isSyncing) expect(target).toBeGreaterThanOrEqual(1000);
      const asked = numberIn(frames, /(\d+) ページになる$/) ?? 0;
      expect(asked).toBeGreaterThanOrEqual(target === 0 ? 0 : target + 1);
      const limit = cleaner.isSyncing ? before.lsn + MARGIN - SYNC + 2 * MIB + before.cleaner.lsnRate * 3 : lsn;
      if (tail < limit && tail < lsn) expect(written).toBe(asked);
    });
  });

  it("follows the flows of the model, names rules the model has, and says what the operation leaves on its last frame only", async () => {
    await checkEach((_, __, frames) => {
      expect(missingEdgesIn(flows, frames)).toEqual([]);
      const refs = frames.flatMap(({ rules: named = [] }) => named);
      expect(refs.filter((ref) => !isInRules(rules, ref) || ruleTitle(ref.rule) === "")).toEqual([]);
      expect(frames.map(({ result }) => result !== undefined)).toEqual(
        frames.map((_frame, at) => at === frames.length - 1),
      );
    });
  });
});
