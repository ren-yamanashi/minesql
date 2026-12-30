import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { BLOCK, DATA, HEADER } from "../../redo-overview/figures/lsn";
import { examples } from "../examples";
import { copiedLsn, currentLsn, endOf, type Log, pageOf, startLog, startOf, transactionOf } from "../log";
import { redoFlows, redoRules } from "../model-text";
import { ruleTitle } from "../rule-title";
import { BYTES, type TransactionId, TRANSACTIONS } from "../scale";
import { after, canRun, type Operation, run } from "./run";
import type { Frame } from "./trace";

const change = (by: TransactionId): Operation => ({ kind: "change", by });
const reserve = (by: TransactionId): Operation => ({ kind: "reserve", by });
const copy = (by: TransactionId): Operation => ({ kind: "copy", by });
const commit = (by: TransactionId): Operation => ({ kind: "commit", by });
const write: Operation = { kind: "write" };
const flush: Operation = { kind: "flush" };

const last = (frames: readonly Frame[]): Log => frames.at(-1)?.log as Log;
const stateOf = (log: Log, id: TransactionId) => transactionOf(log, id).state;
const stepsOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ path }) => path.map(({ step, answer }) => (answer === undefined ? step : `${step}:${answer}`)));
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ rules = [] }) => rules.map(({ rule }) => rule));

const FIRST = 8204;

describe("run", () => {
  it("takes a change through the steps of a mini-transaction and leaves its records in the log buffer only", () => {
    // WHEN
    const frames = run(startLog(), change(1));

    // THEN
    expect(stepsOf(frames)).toEqual(["modify", "reserve", "copy", "add-to-flush-list", "release"]);
    expect(copiedLsn(last(frames))).toBe(FIRST + 160);
    expect(last(frames)).toMatchObject({ written: FIRST, synced: FIRST, flush: [{ page: "ページ 11", lsn: FIRST }] });
  });

  it("counts the header and the checksum of a log block in the LSN of a change that goes over to the next block", () => {
    // GIVEN 480 of the 496 bytes of data of the first block
    const log = after(startLog(), [change(1), change(2), change(3)]);

    // WHEN
    const mtr = last(run(log, change(1))).mtrs.at(-1);

    // THEN
    expect(mtr && [startOf(mtr), endOf(mtr)]).toEqual([FIRST + 480, FIRST + 640 + 16]);
  });

  it("keeps a commit waiting after the write and returns it after the synchronization", () => {
    // GIVEN
    const log = after(startLog(), [change(1), commit(1)]);

    // WHEN
    const written = last(run(log, write));
    const synced = last(run(written, flush));

    // THEN
    expect([log, written, synced].map((one) => stateOf(one, 1))).toEqual(["waiting", "waiting", "committed"]);
  });

  it("returns two commits by one synchronization", () => {
    // GIVEN
    const log = after(startLog(), [change(1), change(2), commit(1), commit(2), write]);

    // WHEN
    const frames = run(log, flush);

    // THEN
    expect([stateOf(last(frames), 1), stateOf(last(frames), 2)]).toEqual(["committed", "committed"]);
    expect(rulesOf(frames)).toContain("group-commit");
  });

  it("writes up to the gap of a transaction that has not copied, and past it once the transaction has", () => {
    // GIVEN
    const log = after(startLog(), [change(1), reserve(2), change(3), commit(3)]);

    // WHEN
    const stopped = last(run(log, write));
    const resumed = after(stopped, [copy(2), write]);

    // THEN
    expect(stopped.written).toBe(FIRST + 160);
    expect(stateOf(after(stopped, [flush]), 3)).toBe("waiting");
    expect(resumed.written).toBe(currentLsn(log));
  });

  it("puts a page at the head of the flush list after a page with a larger LSN, and says that the order differs", () => {
    // GIVEN
    const log = after(startLog(), [reserve(1), change(2)]);

    // WHEN
    const frames = run(log, copy(1));

    // THEN
    expect(last(frames).flush.map(({ lsn }) => lsn)).toEqual([FIRST, FIRST + 160]);
    expect(rulesOf(frames)).toContain("flush-order-window");
  });

  it("wakes by the flusher within one wait event, and by its notifier over more than one", () => {
    // GIVEN
    const within = after(startLog(), [change(1), commit(1), write]);
    const over = after(startLog(), [change(1), change(2), change(3), change(1), commit(1), write]);

    // WHEN
    const [byFlusher, byNotifier] = [within, over].map((log) => rulesOf(run(log, flush)));

    // THEN
    expect(byFlusher).toContain("notify-by-flusher");
    expect(byNotifier).toContain("notify-up-to-synced");
  });

  it("puts a thread to sleep again that wakes before the LSN it waits for", () => {
    // GIVEN the changes in the first block and both commits in the next, so that they share a wait event
    const log = after(startLog(), [change(1), change(2), change(1), commit(1), write, commit(2)]);

    // WHEN
    const frames = run(log, flush);

    // THEN
    expect(frames.some(({ text }) => text === "トランザクション 2 は、もう 1 度眠る")).toBe(true);
    expect([stateOf(last(frames), 1), stateOf(last(frames), 2)]).toEqual(["committed", "waiting"]);
  });

  it("leaves a thread asleep whose wait event is after the ones that the synchronization passed", () => {
    // GIVEN the commit of 1 written in the first block, and the commit of 2 in a later one that is not written
    const log = after(startLog(), [change(1), commit(1), write, change(2), change(2), change(3), commit(2)]);

    // WHEN
    const frames = run(log, flush);

    // THEN
    expect(frames.flatMap(({ focus }) => focus?.transactions ?? [])).not.toContain(2);
    expect([stateOf(last(frames), 1), stateOf(last(frames), 2)]).toEqual(["committed", "waiting"]);
  });

  it("leaves the events to the notifier when the synchronization passed more than one, even with no thread asleep", () => {
    // GIVEN changes over more than one block, and no commit
    const log = after(startLog(), [change(1), change(2), change(3), change(1), write]);

    // WHEN
    const frames = run(log, flush);

    // THEN
    expect(rulesOf(frames)).toContain("notify-up-to-synced");
    expect(rulesOf(frames)).not.toContain("notify-by-flusher");
  });

  it("cancels the change of a transaction that stopped before the copy, whichever goes down", () => {
    // GIVEN
    const log = after(startLog(), [reserve(1)]);

    // WHEN
    const results = (["server", "os"] as const).map((what) => run(log, { kind: "crash", what }).at(-1)?.result);

    // THEN
    const canceled = "トランザクション 1 の進行中の変更は、コミットしていないので取り消される";
    expect(results).toEqual([canceled, canceled]);
  });

  it("leaves what is written when the server goes down, and only what is synchronized when the OS does", () => {
    // GIVEN a commit that returned, one that is written, and a change in the log buffer
    const [server, os] = examples.slice(-2);

    // WHEN
    const results = [server, os].map(({ log, operation }) => run(log, operation).at(-1)?.result);

    // THEN
    const redo = "トランザクション 2 は、コミットの mini-transaction の redo ログが";
    expect(results[0]).toContain(`${redo}残るので、完了を返す前でもコミット済みになる`);
    expect(results[1]).toContain(`${redo}同期の前なので、残るとは限らない`);
    for (const result of results) {
      expect(result).toContain("トランザクション 1 は、コミットの完了を返しているので、必ず残る");
      expect(result).toContain("トランザクション 3 の進行中の変更は、コミットしていないので取り消される");
    }
  });

  it("cancels a transaction whose commit is in the log buffer only, whichever goes down", () => {
    // GIVEN
    const log = after(startLog(), [change(1), commit(1)]);

    // WHEN
    const results = (["server", "os"] as const).map((what) => run(log, { kind: "crash", what }).at(-1)?.result);

    // THEN
    const canceled = "トランザクション 1 は、コミットの mini-transaction の redo ログが失われるので取り消される";
    expect(results).toEqual([canceled, canceled]);
  });

  it("does nothing when nothing is left to write or to synchronize, and nothing at all after a crash", () => {
    // GIVEN
    const crashed = after(startLog(), [{ kind: "crash", what: "server" }]);

    // WHEN
    const idle = [write, flush].map((operation) => last(run(startLog(), operation)));

    // THEN
    expect(idle).toEqual([startLog(), startLog()]);
    expect(run(crashed, change(1))).toEqual([]);
  });
});

const by = fc.constantFrom(...TRANSACTIONS);
const operation: fc.Arbitrary<Operation> = fc.oneof(
  { weight: 6, arbitrary: fc.record({ kind: fc.constantFrom("change", "reserve", "copy", "commit"), by }) },
  { weight: 4, arbitrary: fc.constantFrom(write, flush) },
);
// By the default size the lists have 10 operations at most
const operations = fc.array(operation, { maxLength: 60, size: "max" });

type Check = (before: Log, one: Operation, frames: Frame[]) => void;

/** Runs the check on each operation that the state before it allows. */
function runEach(list: readonly Operation[], check: Check): void {
  let log = startLog();
  for (const one of list) {
    if (!canRun(log, one)) continue;
    const frames = run(log, one);
    check(log, one, frames);
    log = last(frames);
  }
}

async function checkEach(property: Check): Promise<void> {
  await fc.assert(
    fc.property(operations, (list) => runEach(list, property)),
    // The rarest of the scenes comes up in a few of 100 lists
    { numRuns: 1000 },
  );
}

/** The LSN of the end of the redo log, by counting its bytes one at a time. */
function countedLsn(bytes: number): number {
  let lsn = FIRST;
  for (let byte = 0; byte < bytes; byte += 1) {
    lsn += 1;
    if (lsn % BLOCK === HEADER + DATA) lsn += BLOCK - DATA;
  }
  return lsn;
}

/** The wait event of an LSN, as the rule of the model calculates it. */
const eventAt = (lsn: number): number => Math.floor((lsn - 1) / 512) % 2048;

const isWaitingIn = (log: Log): boolean => log.transactions.some(({ state }) => state === "waiting");
const SCENES: Record<string, (...args: Parameters<Check>) => boolean> = {
  "one synchronization returns two commits": (_, __, frames) => rulesOf(frames).includes("group-commit"),
  "a synchronization returns one commit and leaves another": (before, { kind }, frames) =>
    kind === "flush" &&
    isWaitingIn(last(frames)) &&
    before.transactions.some(({ state }, at) => state === "waiting" && last(frames).transactions[at].state !== state),
  "a synchronization passes one wait event": (_, __, frames) => rulesOf(frames).includes("notify-by-flusher"),
  "a synchronization passes more than one wait event": (_, __, frames) =>
    rulesOf(frames).includes("notify-up-to-synced"),
  "a write stops at a gap": (before, { kind }, frames) =>
    kind === "write" && last(frames).written < currentLsn(before) && last(frames).written > before.written,
  "a page is put before one with a larger LSN in the flush list": (_, __, frames) =>
    rulesOf(frames).includes("flush-order-window"),
  "a change goes over the end of a log block": (_, __, frames) => rulesOf(frames).includes("lsn-in-data-part"),
  "a commit is written and not synchronized": (_, __, frames) =>
    last(frames).transactions.some(
      ({ state, commitLsn = 0 }) => state === "waiting" && commitLsn <= last(frames).written,
    ),
  "a transaction goes on after its commit returned": (before, one) =>
    one.kind === "change" && stateOf(before, one.by) === "committed",
};

describe("run, on any redo log", () => {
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

  it("gives the mini-transactions ranges without a gap, whose LSN counts the headers and the checksums", async () => {
    await checkEach((_, __, frames) => {
      const { mtrs } = last(frames);
      const lengths = mtrs.map(({ data }) => data.to - data.from);
      const ends = lengths.map((_length, at) =>
        countedLsn(lengths.slice(0, at + 1).reduce((sum, one) => sum + one, 0)),
      );
      expect(mtrs.map(endOf)).toEqual(ends);
      expect(mtrs.map(startOf)).toEqual([FIRST, ...ends].slice(0, mtrs.length));
      expect(ends.filter((lsn) => lsn % BLOCK < HEADER || lsn % BLOCK >= HEADER + DATA)).toEqual([]);
    });
  });

  it("synchronizes only what is written, writes only what is copied without a gap, and never goes back", async () => {
    await checkEach((before, _, frames) => {
      let earlier = before;
      for (const { log } of frames) {
        expect(log.synced).toBeLessThanOrEqual(log.written);
        expect(log.mtrs.filter((mtr) => !mtr.isCopied && startOf(mtr) < log.written)).toEqual([]);
        expect(log.synced).toBeGreaterThanOrEqual(earlier.synced);
        expect(log.written).toBeGreaterThanOrEqual(earlier.written);
        earlier = log;
      }
    });
  });

  it("writes all that is copied without a gap, and synchronizes all that is written", async () => {
    await checkEach((before, { kind }, frames) => {
      const gap = before.mtrs.find(({ isCopied }) => !isCopied);
      const end = gap === undefined ? currentLsn(before) : startOf(gap);
      expect(last(frames).written).toBe(kind === "write" ? end : before.written);
      expect(last(frames).synced).toBe(kind === "flush" ? before.written : before.synced);
    });
  });

  it("returns a commit when, and only when, the redo log is synchronized up to its end LSN", async () => {
    await checkEach((_, __, frames) => {
      const { transactions, synced, mtrs } = last(frames);
      for (const { id, state, commitLsn } of transactions) {
        if (state !== "waiting" && state !== "committed") continue;
        const record = mtrs.findLast((mtr) => mtr.by === id);
        expect(record?.kind).toBe("commit");
        expect(record && endOf(record)).toBe(commitLsn);
        expect(state === "committed").toBe((commitLsn as number) <= synced);
      }
    });
  });

  it("leaves every commit that returned after a crash of either kind", async () => {
    await checkEach((_, __, frames) => {
      const log = last(frames);
      for (const what of ["server", "os"] as const) {
        const [frame] = run(log, { kind: "crash", what });
        const surviving = Number(frame.text?.match(/LSN (\d+)/)?.[1]);
        const returned = log.transactions.filter(({ state }) => state === "committed");
        expect(returned.filter(({ commitLsn = 0 }) => commitLsn > surviving)).toEqual([]);
        expect(surviving).toBe(what === "server" ? log.written : log.synced);
      }
    });
  });

  it("releases the latch of a page only once its records are copied and the page is in the flush list", async () => {
    await checkEach((before, _, frames) => {
      let earlier = before;
      for (const { log } of frames) {
        for (const { id, latched } of earlier.transactions) {
          if (latched === undefined || transactionOf(log, id).latched !== undefined) continue;
          expect(earlier.mtrs.filter((mtr) => mtr.by === id && !mtr.isCopied)).toEqual([]);
          expect(earlier.flush.map(({ page }) => page)).toContain(latched);
        }
        earlier = log;
      }
    });
  });

  it("holds the latch of a page from its change until the page is in the flush list, and leaves it only to a stopped transaction", async () => {
    await checkEach((_, one, frames) => {
      if (one.kind === "change" || one.kind === "reserve" || one.kind === "copy") {
        const holding = frames.filter(({ path }) => path.every(({ step }) => step !== "release"));
        expect(holding.map(({ log }) => transactionOf(log, one.by).latched)).toEqual(
          holding.map(() => pageOf(one.by, "change")),
        );
      }
      for (const { state, latched } of last(frames).transactions)
        expect(latched !== undefined).toBe(state === "copying");
    });
  });

  it("reserves a range at the step that reserves and not while it collects, and copies no record to it yet", async () => {
    await checkEach((before, { kind }, frames) => {
      if (kind !== "change" && kind !== "reserve") return;
      const [modify, reserved] = frames;
      expect(stepsOf([modify, reserved])).toEqual(["modify", "reserve"]);
      expect(modify.log.mtrs).toEqual(before.mtrs);
      expect(reserved.log.mtrs.slice(0, -1)).toEqual(before.mtrs);
      expect(reserved.log.mtrs.at(-1)?.isCopied).toBe(false);
    });
  });

  it("says that the LSN passes a header and a checksum when, and only when, it moves by more than the bytes reserved", async () => {
    await checkEach((before, { kind }, frames) => {
      if (kind !== "change" && kind !== "reserve") return;
      const isPast = currentLsn(last(frames)) - currentLsn(before) > BYTES.change;
      expect(rulesOf(frames).includes("lsn-in-data-part")).toBe(isPast);
    });
  });

  it("wakes the threads on the events that the synchronization passed, by the flusher when it is one event", async () => {
    await checkEach((before, { kind }, frames) => {
      if (kind !== "flush" || before.synced === before.written) return;
      const [first, final] = [eventAt(before.synced + 1), eventAt(before.written)];
      const waiting = before.transactions.filter(({ state }) => state === "waiting");
      const passed = waiting.filter(({ commitLsn = 0 }) => eventAt(commitLsn) >= first && eventAt(commitLsn) <= final);
      const [, notice] = frames;
      expect(notice.focus?.transactions).toEqual(passed.map(({ id }) => id));
      expect(notice.note).toContain(first === final ? `${first} 番の` : `${first} 番から ${final} 番までの`);
      expect(notice.text?.startsWith("同期のスレッドが")).toBe(first === final);
      expect(rulesOf([notice]).includes("notify-by-flusher")).toBe(first === final);
      expect(rulesOf([notice]).includes("notify-up-to-synced")).toBe(first !== final);
    });
  });

  it("sleeps on the event of the LSN that the commit waits for", async () => {
    await checkEach((_, one, frames) => {
      if (one.kind !== "commit") return;
      const { commitLsn = 0 } = transactionOf(last(frames), one.by);
      expect(frames.at(-1)?.note).toContain(`${eventAt(commitLsn)} 番の待ちのイベントで眠る`);
    });
  });

  it("starts nothing of a transaction that waits for its commit", async () => {
    await checkEach((_, __, frames) => {
      const log = last(frames);
      const waiting = log.transactions.filter(({ state }) => state === "waiting");
      const started = waiting.flatMap(({ id }) => [change(id), reserve(id), copy(id), commit(id)]);
      expect(started.filter((one) => canRun(log, one))).toEqual([]);
    });
  });

  it("calls it a group commit only when two commits or more return, and an order that differs only when a larger LSN is ahead", async () => {
    await checkEach((before, _, frames) => {
      const committed = (log: Log) => log.transactions.filter(({ state }) => state === "committed").map(({ id }) => id);
      const returned = committed(last(frames)).filter((id) => !committed(before).includes(id));
      expect(rulesOf(frames).includes("group-commit")).toBe(returned.length > 1);
      const { flush: list } = last(frames);
      const isAdded = list.length > before.flush.length;
      const differs = isAdded && before.flush.some(({ lsn }) => lsn > list[0].lsn);
      expect(rulesOf(frames).includes("flush-order-window")).toBe(differs);
    });
  });

  it("keeps each dirty page once in the flush list, with the start LSN of its first change", async () => {
    await checkEach((_, __, frames) => {
      const { flush: list, mtrs } = last(frames);
      expect(new Set(list.map(({ page }) => page)).size).toBe(list.length);
      const firsts = TRANSACTIONS.flatMap((id) =>
        (["change", "commit"] as const).flatMap((kind) => {
          const first = mtrs.find((mtr) => mtr.by === id && mtr.kind === kind);
          return first?.isCopied ? [startOf(first)] : [];
        }),
      );
      expect(list.map(({ lsn }) => lsn).toSorted((a, b) => a - b)).toEqual(firsts.toSorted((a, b) => a - b));
    });
  });

  it("follows the flows of the model, names rules the model has, and says what the operation leaves on its last frame only", async () => {
    await checkEach((_, __, frames) => {
      expect(missingEdgesIn(redoFlows, frames)).toEqual([]);
      const refs = frames.flatMap(({ rules = [] }) => rules);
      expect(refs.filter((ref) => !isInRules(redoRules, ref) || ruleTitle(ref.rule) === "")).toEqual([]);
      expect(frames.map(({ result }) => result !== undefined)).toEqual(
        frames.map((_frame, at) => at === frames.length - 1),
      );
    });
  });
});
