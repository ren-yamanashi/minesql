import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, rules } from "../model-text";
import { ruleTitle } from "../rule-title";
import { FIRST_LSN, HASH_LIMIT, POOL_PAGES, RECORD, RESERVED_PAGES, type TransactionId, TRANSACTIONS } from "../scale";
import {
  type Body,
  currentLsn,
  dirtyPages,
  type Disk,
  endOf,
  type HashEntry,
  historyOf,
  inState,
  type LogRecord,
  type Memory,
  type Page,
  type PageId,
  PAGES,
  ROWS,
  type RowId,
  rowOf,
  seenPage,
  type Server,
  startServer,
  syncedLsn,
  transactionOf,
  undoOf,
} from "../server";
import { after, canRun, type Operation, run, runAll } from "./run";
import type { Frame } from "./trace";

const change = (by: TransactionId, row: RowId): Operation => ({ kind: "change", by, row });
const commit = (by: TransactionId): Operation => ({ kind: "commit", by });
const write = (page: PageId): Operation => ({ kind: "write", page });
const sync: Operation = { kind: "sync", upTo: "all" };
const syncOne: Operation = { kind: "sync", upTo: "one" };
const checkpoint: Operation = { kind: "checkpoint" };
const crash: Operation = { kind: "crash" };
const start: Operation = { kind: "start" };
const rollback: Operation = { kind: "rollback" };

const last = (frames: readonly Frame[]): Server => frames.at(-1)?.server as Server;
const memoryOf = ({ memory }: Server): Memory => memory as Memory;
const valuesOf = (server: Server): number[] => ROWS.map((row) => rowOf(server, row).value);
const statesOf = (server: Server): string[] => memoryOf(server).transactions.map(({ state }) => state);
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ rules: shown = [] }) => shown.map(({ rule }) => rule));
const passes = (frames: readonly Frame[], step: string, answer?: string): boolean =>
  frames.some(({ path }) => path.some((visit) => visit.step === step && visit.answer === answer));

describe("run", () => {
  it("行の変更は、undo ページの変更を先に記録し、データファイルのページを変えない", () => {
    // WHEN
    const server = last(run(startServer(), change(1, 10)));

    // THEN
    expect(memoryOf(server).log.map(({ page }) => page)).toEqual(["undo1", "page4"]);
    expect(valuesOf(server)).toEqual([101, 25, 35, 45]);
    expect(server.disk).toEqual(startServer().disk);
  });

  it("コミットは、2 つの redo ログレコードと区切りを書き、最後まで同期されると完了を返す", () => {
    // GIVEN
    const waiting = after(startServer(), [change(1, 10), sync, commit(1)]);

    // WHEN
    const [middle, whole] = [
      [syncOne, syncOne],
      [syncOne, syncOne, syncOne],
    ].map((list) => after(waiting, list));

    // THEN
    expect(memoryOf(waiting).log.map(({ page }) => page)).toEqual(["undo1", "header", undefined]);
    expect([statesOf(middle)[0], statesOf(whole)[0]]).toEqual(["waiting", "committed"]);
  });

  it("ほかのトランザクションが変えて、まだ終わっていない行は変えられない", () => {
    // GIVEN
    const active = after(startServer(), [change(1, 10), sync]);
    const restored = after(active, [crash, start]);

    // WHEN
    const canChange = [active, restored, after(active, [commit(1)]), after(restored, [rollback])].map((server) =>
      canRun(server, change(2, 10)),
    );

    // THEN
    expect(canChange).toEqual([false, false, true, true]);
  });

  it("クラッシュの後は、起動だけができる", () => {
    // WHEN
    const crashed = after(startServer(), [change(1, 10), crash]);

    // THEN
    expect(crashed.memory).toBeUndefined();
    expect(run(crashed, change(1, 20))).toEqual([]);
    expect(canRun(crashed, start)).toBe(true);
  });

  it("チェックポイントは、ダーティーページの最初の変更の手前まで進み、ダーティーページが無ければ今の LSN まで進む", () => {
    // GIVEN ページ 4 だけがダーティーページとして残る
    const server = after(startServer(), [change(1, 10), write("undo1")]);

    // WHEN
    const [behind, whole] = [[checkpoint], [write("page4"), checkpoint]].map((list) => after(server, list));

    // THEN
    expect([behind.disk.checkpoint, whole.disk.checkpoint]).toEqual([FIRST_LSN + 10, FIRST_LSN + 20]);
  });

  const outcomes: Record<string, { values: number[]; states: string[]; shows: string[] }> = {
    "コミットした変更は残り、していない変更は消える": {
      values: [101, 25, 35, 45],
      states: ["ended", "rolled-back", "idle"],
      shows: ["apply-by-page-lsn", "restored-state", "rollback-as-usual"],
    },
    コミットの同期の前にクラッシュした: {
      values: [101, 25, 35, 45],
      states: ["restored", "idle", "idle"],
      shows: ["implicit-lock"],
    },
    コミットを区切りまで読めない: {
      values: [101, 25, 35, 45],
      states: ["restored", "idle", "idle"],
      shows: ["complete-mini-transaction-only"],
    },
    データファイルに先に届いた変更を戻す: {
      values: [15, 25, 35, 45],
      states: ["rolled-back", "idle", "idle"],
      shows: ["rollback-active-whole", "rollback-as-usual"],
    },
    もうページに入っている変更を適用しない: {
      values: [103, 102, 35, 45],
      states: ["ended", "idle", "idle"],
      shows: ["apply-by-page-lsn"],
    },
    破損したページをコピーで直す: {
      values: [101, 102, 35, 45],
      states: ["ended", "idle", "idle"],
      shows: ["repair-from-copy"],
    },
    "ハッシュの上限を超える量の redo ログを適用する": {
      values: [103, 104, 201, 202],
      states: ["ended", "ended", "idle"],
      shows: ["hash-full", "hash-limit", "hash-reserve", "all-through-doublewrite"],
    },
    "正常終了 (設定 1) の後に起動する": {
      values: [101, 25, 201, 45],
      states: ["ended", "restored", "idle"],
      shows: ["recovery-needed", "rollback-rest-background"],
    },
    "正常終了 (設定 2) の後に起動する": {
      values: [101, 25, 35, 45],
      states: ["ended", "idle", "idle"],
      shows: ["collect-by-page"],
    },
  };

  it.each(Object.entries(outcomes))("例「%s」が、題名のとおりの状態を残す", (title, { values, states, shows }) => {
    // GIVEN
    const example = examples.find((one) => one.title === title) as (typeof examples)[number];

    // WHEN
    const frames = runAll(example.server, example.operations);

    // THEN
    expect(valuesOf(last(frames))).toEqual(values);
    expect(statesOf(last(frames))).toEqual(states);
    expect(rulesOf(frames)).toEqual(expect.arrayContaining(shows));
    expect(frames.findIndex(({ result }) => result !== undefined)).toBe(frames.length - 1);
  });

  it("正常終了の設定 0 は、復元したトランザクションを戻し、History List を空にして、全部のページを書き出す", () => {
    // GIVEN
    const { server, operations: shutdown } = examples[9];

    // WHEN
    const stopped = last(runAll(server, shutdown));
    const started = run(stopped, start);

    // THEN
    expect(statesOf(server)[1]).toBe("restored");
    expect(valuesOf(stopped)).toEqual([101, 25, 35, 45]);
    expect(historyOf(stopped)).toEqual([]);
    expect(passes(started, "is-needed", "no")).toBe(true);
    expect(statesOf(last(started))).toEqual(["ended", "ended", "idle"]);
  });

  it("ハッシュの上限は、バッファプールのページの半分を空けた残りの、ページ 3 枚分の 120 バイトになる", () => {
    // GIVEN
    const server = examples.find(({ title }) => title === "ハッシュの上限を超える量の redo ログを適用する")?.server;

    // WHEN
    const stopped = frameOf(run(server as Server, start), "hash-limit");

    // THEN
    expect([POOL_PAGES, RESERVED_PAGES, HASH_LIMIT * RECORD]).toEqual([PAGES.length, 3, 120]);
    expect(rulesOf([stopped as Frame])).toEqual(["hash-full", "hash-limit", "hash-reserve"]);
    expect(stopped?.note).toContain("40 バイト × (バッファプールのページ数 6 − 空けておく分 3) の 120 バイト");
    expect(memoryOf(stopped?.server as Server).hash).toHaveLength(13);
  });

  it("ハッシュの上限を超えても、適用するレコードが無ければ、何も書き出さずにバッファプールとハッシュを空にする", () => {
    // GIVEN 変更がどれもデータファイルに届いていて、チェックポイントは進んでいない
    const changes = [change(1, 10), change(1, 20), change(1, 10), change(1, 20), commit(1), change(2, 30)];
    const written = (["page4", "page7", "undo1", "undo2", "header"] as const).map(write);
    const server = after(startServer(), [...changes, change(2, 40), commit(2), sync, ...written, crash]);

    // WHEN
    const frames = run(server, start);

    // THEN
    const emptied = frames.find(({ text }) => text === "バッファプールとハッシュを空にする");
    expect(rulesOf(frames)).toEqual(expect.arrayContaining(["hash-full"]));
    expect(emptied?.note).toBe("書き出すダーティーページは無い。空いたメモリで、redo ログの続きを読む");
    expect(rulesOf(frames)).not.toContain("all-through-doublewrite");
    expect(frames.map(({ server: one }) => one.disk)).toEqual(frames.map(() => server.disk));
    expect(valuesOf(last(frames))).toEqual([103, 104, 201, 202]);
  });

  it("ハッシュの上限を超えたとき、ダーティーページが 1 枚だけでも、空にする前にデータファイルに書く", () => {
    // GIVEN ページ 7 の変更だけがデータファイルに届いていない
    const changes = [change(1, 10), change(1, 20), change(1, 10), change(1, 20), commit(1), change(2, 30)];
    const written = (["page4", "undo1", "undo2", "header"] as const).map(write);
    const server = after(startServer(), [...changes, change(2, 40), commit(2), sync, ...written, crash]);

    // WHEN
    const frames = run(server, start);

    // THEN
    const emptied = frames.find(({ text }) => text === "バッファプールとハッシュを空にする")?.server as Server;
    expect(PAGES.filter((id) => emptied.disk.pages[id] !== server.disk.pages[id])).toEqual(["page7"]);
    expect(rowOf(emptied, 30).value).toBe(201);
    expect(emptied.disk.pages.page7.lsn).toBe(FIRST_LSN + 130);
    expect(valuesOf(last(frames))).toEqual([103, 104, 201, 202]);
  });

  it("ハッシュの上限を超えた後の続きでも、区切りまで読めない mini-transaction を捨てる", () => {
    // GIVEN 上限を超える量のレコードの後に、コミットの 3 個のうち 1 個だけが同期される
    const changes = [change(1, 10), change(1, 20), change(1, 10), change(1, 20), commit(1), change(2, 30)];
    const server = after(startServer(), [...changes, change(2, 40), sync, commit(2), syncOne, crash]);

    // WHEN
    const frames = run(server, start);

    // THEN
    const discarded = frames.findIndex((frame) => rulesOf([frame]).includes("complete-mini-transaction-only"));
    expect(server.disk.redo).toHaveLength(16);
    expect(rulesOf(frames.slice(0, discarded))).toEqual(expect.arrayContaining(["hash-full"]));
    expect(last(frames).disk.redo).toEqual(server.disk.redo.slice(0, 15));
    expect(valuesOf(last(frames))).toEqual([103, 104, 201, 202]);
    expect(statesOf(last(frames))).toEqual(["ended", "restored", "idle"]);
  });

  it("undo ログだけがディスクに届いた変更は、行を戻さずに飛ばす", () => {
    // GIVEN undo ログレコードは同期され、行の変更は同期の前に失われる
    const server = after(startServer(), [change(1, 10), syncOne, crash, start]);

    // WHEN
    const frames = run(server, rollback);

    // THEN
    expect(frames[0].text).toContain("飛ばす");
    expect(valuesOf(last(frames))).toEqual([15, 25, 35, 45]);
    expect(statesOf(last(frames))[0]).toBe("rolled-back");
  });

  it("最後の結果に、残った変更と戻した変更をトランザクションごとに出す", () => {
    // GIVEN トランザクション 1 はコミットし、2 は進行中で、3 は何も同期していない
    const server = after(startServer(), [change(1, 10), commit(1), change(2, 30), sync, change(3, 40), crash]);

    // WHEN
    const started = run(server, start);
    const rolledBack = run(last(started), rollback);

    // THEN
    expect(started.at(-1)?.result).toBe(
      "トランザクション 1 の変更は残った (行 10 は 101)。トランザクション 2 の変更は、これから戻す。トランザクション 3 の変更は、redo ログがディスクに届いていなかったので消えた。次に「バックグラウンドで 1 つ戻す」を押すと戻る",
    );
    expect(rolledBack.at(-1)?.result).toContain("トランザクション 2 の変更は、コミットが済んでいなかったので戻した");
    expect(rolledBack.at(-1)?.result).not.toContain("次に");
  });
});

const by = fc.constantFrom(...TRANSACTIONS);
const row = fc.constantFrom(...ROWS);
const page = fc.constantFrom(...PAGES);
const operation: fc.Arbitrary<Operation> = fc.oneof(
  { weight: 12, arbitrary: fc.record({ kind: fc.constant("change"), by, row }) },
  { weight: 6, arbitrary: fc.record({ kind: fc.constant("commit"), by }) },
  { weight: 2, arbitrary: fc.constant(sync) },
  { weight: 12, arbitrary: fc.constant(syncOne) },
  { weight: 5, arbitrary: fc.record({ kind: fc.constant("write"), page }) },
  { weight: 2, arbitrary: fc.constant(checkpoint) },
  { weight: 3, arbitrary: fc.constant(crash) },
  { weight: 2, arbitrary: fc.record({ kind: fc.constant("crash-in-write"), page }) },
  { weight: 2, arbitrary: fc.record({ kind: fc.constant("shutdown"), setting: fc.constantFrom(0, 1, 2) }) },
  { weight: 6, arbitrary: fc.constant(start) },
  { weight: 2, arbitrary: fc.constant(rollback) },
);
// By the default size the lists have 10 operations at most, too few to stop again with a transaction left to roll back
const operations = fc.array(operation, { maxLength: 40, size: "max" });

type Check = (before: Server, one: Operation, frames: Frame[]) => void;

/** Runs the check on each operation that the state before it allows, and then starts the server and rolls back the rest. */
function checkList(list: readonly Operation[], check: Check): void {
  let server = startServer();
  const step = (one: Operation) => {
    if (!canRun(server, one)) return;
    const frames = run(server, one);
    check(server, one, frames);
    server = last(frames);
  };
  list.forEach(step);
  for (const one of [start, rollback, rollback, rollback]) step(one);
}

/** Each list gets a check of its own, since a check can remember what it has seen of the list. */
async function checkEach(makeCheck: () => Check): Promise<void> {
  await fc.assert(
    fc.property(operations, (list) => checkList(list, makeCheck())),
    { numRuns: 1000 },
  );
}

type Changed = { by: TransactionId; row: RowId; value: number };

/** What the rows should be, kept as nothing but the changes in their order and the LSN at the end of each commit. */
class Expected {
  private changes: Changed[] = [];
  private readonly commits = new Map<TransactionId, number>();
  readonly returned = new Set<TransactionId>();

  record(before: Server, one: Operation, frames: readonly Frame[]): void {
    const server = last(frames);
    for (const frame of frames)
      for (const id of frame.server.memory === undefined ? [] : inState(frame.server.memory, "committed"))
        this.returned.add(id);
    if (one.kind === "change") {
      const nth = this.changes.filter((change) => change.by === one.by).length + 1;
      this.changes.push({ by: one.by, row: one.row, value: one.by * 100 + nth });
    }
    if (one.kind === "commit") this.commits.set(one.by, currentLsn(server.disk, memoryOf(server)));
    if (before.memory === undefined || server.memory !== undefined) return;
    const synced = syncedLsn(server.disk);
    for (const [id, lsn] of this.commits) if (lsn > synced) this.commits.delete(id);
    this.changes = this.changes.filter((change) => this.commits.has(change.by));
  }

  survives(id: TransactionId): boolean {
    return this.commits.has(id);
  }

  values(): number[] {
    return ROWS.map((name, at) => this.changes.findLast((one) => one.row === name)?.value ?? (at + 1) * 10 + 5);
  }
}

/** The records up to the last one that ends a mini-transaction. */
const completeOf = (records: readonly LogRecord[]): LogRecord[] =>
  records.slice(0, records.findLastIndex(({ isAlone, page: on }) => isAlone || on === undefined) + 1);

/** The body of a page after all the changes that the records have for it, from the first state of the page. */
function rebuilt(id: PageId, records: readonly LogRecord[]): Body {
  const first = startServer().disk.pages[id].body;
  const changes = records.flatMap((record) => (record.page === id && record.change ? [record.change] : []));
  if (first.kind === "data") {
    const rows = changes.flatMap((one) => (one.kind === "row" ? [[one.row, one.to]] : []));
    return { ...first, rows: { ...first.rows, ...Object.fromEntries(rows) } };
  }
  if (first.kind === "header")
    return { ...first, history: changes.flatMap((one) => (one.kind === "history" ? [one.to] : [])).at(-1) ?? [] };
  const undone = changes.flatMap((one) => (one.kind === "undo-record" ? [one.record] : []));
  if (changes.length === 0) return first;
  return { ...first, state: changes.at(-1)?.kind === "undo-end" ? "kept" : "active", records: undone };
}

const frameOf = (frames: readonly Frame[], rule: string): Frame | undefined =>
  frames.find((frame) => rulesOf([frame]).includes(rule));

/** The end LSN of the mini-transaction that the record is in. */
const mtrEndOf = (records: readonly LogRecord[], record: LogRecord): number =>
  endOf(
    records.slice(records.indexOf(record)).find(({ isAlone, page: on }) => isAlone || on === undefined) as LogRecord,
  );

type Round = { hash: readonly HashEntry[]; applied: readonly HashEntry[]; emptied?: Server };

/** What a startup read into the hash each time, as it was read and as it was applied, and the server once the hash
 * over its limit was emptied. */
function roundsOf(frames: readonly Frame[]): Round[] {
  const starts = frames.flatMap((frame, at) => (rulesOf([frame]).includes("collect-by-page") ? [at] : []));
  return starts.map((from, nth) => {
    const until = starts[nth + 1] ?? frames.length;
    const round = frames.slice(from, until);
    const emptied = round.find(({ text }) => text === "バッファプールとハッシュを空にする")?.server;
    const applied = round.findLast(({ server }) => (server.memory?.hash ?? []).length > 0)?.server.memory?.hash;
    return { hash: memoryOf(frames[from].server).hash ?? [], applied: applied ?? [], emptied };
  });
}

/** The disk as a startup reads its pages, after the repair. */
const repairedDisk = (frames: readonly Frame[]): Disk => frameOf(frames, "read-from-checkpoint")?.server.disk as Disk;

describe("run, どの操作の列でも", () => {
  it("進行中のものが残っていなければ、行は、コミットが残ったトランザクションの変更だけを順に当てた値になる", async () => {
    await checkEach(() => {
      const expected = new Expected();
      return (before, one, frames) => {
        expected.record(before, one, frames);
        const server = last(frames);
        const isStopped = server.memory === undefined;
        for (const id of isStopped ? expected.returned : []) expect(expected.survives(id)).toBe(true);
        if (isStopped || inState(memoryOf(server), "restored").length > 0) return;
        expect(valuesOf(server)).toEqual(expected.values());
      };
    });
  });

  it("クラッシュリカバリが要るのは、2 つの LSN が違うか、チェックポイントより後にレコードがあるときだけになる", async () => {
    await checkEach(() => ({ disk }, { kind }, frames) => {
      if (kind !== "start") return;
      const isNeeded = disk.checkpoint !== disk.flushLsn || syncedLsn(disk) > disk.checkpoint;
      expect(passes(frames, "is-needed", "yes")).toBe(isNeeded);
      expect(passes(frames, "repair-apply")).toBe(isNeeded);
      expect(passes(frames, "is-needed", "no")).toBe(!isNeeded);
    });
  });

  it("正常終了の設定 0 と 1 の後は適用が要らず、2 の後は、チェックポイントより後にレコードがあれば要る", async () => {
    await checkEach(() => ({ disk, stop }, { kind }, frames) => {
      if (kind !== "start" || typeof stop?.how !== "number") return;
      const isRecovered = passes(frames, "repair-apply");
      if (stop.how !== 2) expect(isRecovered).toBe(false);
      else if (syncedLsn(disk) > disk.checkpoint) expect(isRecovered).toBe(true);
    });
  });

  it("正常終了の設定 0 と 1 はページと 2 つの LSN を最後まで書き、2 はページにもフラッシュ LSN にも触れない", async () => {
    await checkEach(() => (before, one, frames) => {
      if (one.kind !== "shutdown") return;
      const { disk } = last(frames);
      if (one.setting === 2) {
        const { pages, flushLsn, checkpoint: lsn, copies } = before.disk;
        expect(disk).toMatchObject({ pages, flushLsn, checkpoint: lsn, copies });
        return;
      }
      expect([disk.checkpoint, disk.flushLsn]).toEqual([syncedLsn(disk), syncedLsn(disk)]);
      for (const id of PAGES) expect(disk.pages[id].body).toEqual(rebuilt(id, disk.redo));
    });
  });

  it("修復は、破損したページだけをコピーの中身に変え、破損したページを残さない", async () => {
    await checkEach(() => ({ disk }, { kind }, frames) => {
      if (kind !== "start" || !passes(frames, "repair-apply")) return;
      for (const id of PAGES) {
        const { isTorn, ...content }: Page & { isTorn: boolean } = repairedDisk(frames).pages[id];
        const { isTorn: wasTorn, ...old } = disk.pages[id];
        expect(isTorn).toBe(false);
        expect(content).toEqual(wasTorn ? disk.copies.find((copy) => copy.page === id)?.content : old);
      }
      const repairs = frames.filter((frame) => rulesOf([frame]).includes("repair-from-copy"));
      expect(repairs.flatMap(({ focus }) => focus?.files ?? [])).toEqual(PAGES.filter((id) => disk.pages[id].isTorn));
    });
  });

  it("起動の最初のステップで、ダブルライトファイルにあるコピーの全部がメモリに入る", async () => {
    await checkEach(() => ({ disk }, { kind }, frames) => {
      if (kind !== "start") return;
      expect(rulesOf([frames[0]])).toEqual(["load-copies"]);
      expect(memoryOf(frames[0].server).copies).toEqual(disk.copies);
    });
  });

  it("ハッシュに入るのは、チェックポイント以後の、最後まで読めた mini-transaction のレコードの全部になる", async () => {
    await checkEach(() => ({ disk }, { kind }, frames) => {
      if (kind !== "start" || !passes(frames, "repair-apply")) return;
      const complete = completeOf(disk.redo);
      const wanted = complete.filter((one) => one.start >= disk.checkpoint && one.page !== undefined);
      expect(roundsOf(frames).flatMap(({ hash }) => hash.map(({ record }) => record))).toEqual(wanted);
      expect(last(frames).disk.redo).toEqual(complete);
      expect(rulesOf(frames).includes("complete-mini-transaction-only")).toBe(complete.length < disk.redo.length);
    });
  });

  it("ハッシュに集めるのは、上限を超えた mini-transaction までで、続きは、集めた分がデータファイルに届いて、メモリが空になってから読む", async () => {
    await checkEach(() => (_, { kind }, frames) => {
      if (kind !== "start" || !passes(frames, "repair-apply")) return;
      const rounds = roundsOf(frames);
      for (const [at, { hash, emptied }] of rounds.entries()) {
        const isLast = at === rounds.length - 1;
        const ends = hash.map(({ end }) => end);
        const before = hash.filter(({ end }) => end < Math.max(...ends));
        expect(hash.length > HASH_LIMIT).toBe(!isLast);
        expect(before.length).toBeLessThanOrEqual(HASH_LIMIT);
        expect(emptied === undefined).toBe(isLast);
        if (emptied === undefined) continue;
        expect([emptied.memory?.pages, emptied.memory?.hash]).toEqual([{}, []]);
        for (const { page: on, end } of hash) expect(emptied.disk.pages[on].lsn).toBeGreaterThanOrEqual(end);
      }
      expect(rulesOf(frames).filter((rule) => rule === "hash-full")).toHaveLength((rounds.length - 1) * 2);
      const collected = frames.filter((frame) => rulesOf([frame]).includes("collect-by-page"));
      expect(collected.map((frame) => rulesOf([frame]).includes("read-from-checkpoint"))).toEqual(
        collected.map((_frame, at) => at === 0),
      );
    });
  });

  it("適用するのは、開始 LSN がデータファイルのページの Page LSN 以上のレコードの全部になる", async () => {
    await checkEach(() => (_, { kind }, frames) => {
      if (kind !== "start" || !passes(frames, "repair-apply")) return;
      const { pages, checkpoint: from } = repairedDisk(frames);
      const { redo } = last(frames).disk;
      const judged = frames.findLast(({ server }) => server.memory?.hash !== undefined)?.server as Server;
      const fates = roundsOf(frames).flatMap(({ applied }) => applied);
      expect(fates.map(({ record }) => record)).toEqual(
        redo.filter((one) => one.start >= from && one.page !== undefined),
      );
      for (const { record, page: on, fate } of fates)
        expect(fate).toBe(record.start >= pages[on].lsn ? "applied" : "skipped");
      for (const id of PAGES) {
        const applied = redo.filter((one) => one.page === id && one.start >= pages[id].lsn);
        const newest = applied.at(-1);
        const lsn = newest === undefined ? pages[id].lsn : mtrEndOf(redo, newest);
        // An earlier round of a hash over its limit leaves the page in the data file only
        if (applied.length > 0) expect(seenPage(judged, id).lsn).toBe(lsn);
      }
    });
  });

  it("起動の後のデータファイルのページは、最後まで読めた redo ログを最初から当てたページと同じになり、ダーティーページは無い", async () => {
    await checkEach(() => (_, { kind }, frames) => {
      if (kind !== "start") return;
      const { disk, memory } = last(frames);
      for (const id of PAGES) expect(disk.pages[id].body).toEqual(rebuilt(id, disk.redo));
      expect(dirtyPages(memory as Memory)).toEqual([]);
      expect(memory?.hash).toBeUndefined();
    });
  });

  it("適用したページは、書き出すまでダーティーページになり、最初に適用したレコードの LSN を持つ", async () => {
    await checkEach(() => (_, { kind }, frames) => {
      if (kind !== "start") return;
      const applied = frames.filter((frame) => rulesOf([frame]).includes("apply-by-page-lsn")).at(-1);
      if (applied === undefined) return;
      const { hash = [], pages } = memoryOf(applied.server);
      for (const id of PAGES) {
        const first = hash.find((entry) => entry.page === id && entry.fate === "applied");
        expect(pages[id]?.firstLsn).toBe(first?.record.start);
      }
    });
  });

  it("復元するのは、ディスクの redo ログで変更があり、終わっていないトランザクションの全部になる", async () => {
    await checkEach(() => ({ disk }, { kind }, frames) => {
      if (kind !== "start") return;
      const complete = completeOf(disk.redo);
      const has = (id: TransactionId, kindOf: string) =>
        complete.some((record) => record.page === `undo${id}` && record.change?.kind === kindOf);
      expect(statesOf(last(frames))).toEqual(
        TRANSACTIONS.map((id) => (has(id, "undo-end") ? "ended" : has(id, "undo-record") ? "restored" : "idle")),
      );
    });
  });

  it("進行中のトランザクションが変えた行は、復元したものも含めて、終わるまでほかのトランザクションが変えられない", async () => {
    await checkEach(() => (_, __, frames) => {
      const server = last(frames);
      if (server.memory === undefined) return;
      for (const name of ROWS) {
        const holder = rowOf(server, name).by;
        if (holder === undefined) continue;
        const { state } = transactionOf(server.memory, holder);
        if (state !== "active" && state !== "restored") continue;
        const others = TRANSACTIONS.filter((id) => id !== holder);
        expect(others.filter((id) => canRun(server, change(id, name)))).toEqual([]);
      }
    });
  });

  it("バックグラウンドのロールバックは、復元したトランザクションを、番号の大きい方から 1 つだけ終える", async () => {
    await checkEach(() => (before, { kind }, frames) => {
      if (kind !== "rollback") return;
      const restored = inState(memoryOf(before), "restored");
      const server = last(frames);
      const id = restored.at(-1) as TransactionId;
      expect(inState(memoryOf(server), "restored")).toEqual(restored.slice(0, -1));
      expect(undoOf(server, id).state).toBe("kept");
      expect(historyOf(server)).toEqual([id, ...historyOf(before)]);
      expect(ROWS.filter((name) => rowOf(server, name).by === id)).toEqual([]);
    });
  });

  it("トランザクションを終える変更は、コミットでもロールバックでも、undo ログと History List と区切りの 1 つの mini-transaction になる", async () => {
    await checkEach(() => (_, { kind }, frames) => {
      // A crash can cut the mini-transaction in the middle
      if (kind === "crash" || kind === "crash-in-write") return;
      const { disk, memory } = last(frames);
      const all = [...disk.redo, ...(memory?.log ?? [])];
      for (const [at, { by: id, change: one }] of all.entries()) {
        if (one?.kind !== "undo-end") continue;
        const group = all.slice(at, at + 3);
        expect(group.map((record) => record.by)).toEqual([id, id, id]);
        expect(group.map((record) => record.change?.kind)).toEqual(["undo-end", "history", undefined]);
        expect(group.map(({ isAlone }) => isAlone)).toEqual([false, false, false]);
      }
    });
  });

  it("正常終了の設定 0 は「進行中」の undo ログも History List の中身も残さず、1 と 2 は復元したものを戻さずに残す", async () => {
    await checkEach(() => (before, one, frames) => {
      if (one.kind !== "shutdown") return;
      const active = (server: Server) => TRANSACTIONS.filter((id) => undoOf(server, id).state === "active");
      const restored = inState(memoryOf(before), "restored");
      const server = one.setting === 2 ? last(run(last(frames), start)) : last(frames);
      expect(active(server)).toEqual(one.setting === 0 ? [] : restored);
      if (one.setting === 0) expect(historyOf(server)).toEqual([]);
      else expect(historyOf(server)).toEqual(expect.arrayContaining([...historyOf(before)]));
    });
  });

  it("どのステップでも、データファイルのページの Page LSN は同期が済んだ LSN を超えず、チェックポイントより前の変更はページに入っている", async () => {
    await checkEach(() => (_, __, frames) => {
      for (const { server } of frames) {
        const { pages, redo, checkpoint: lsn } = server.disk;
        for (const id of PAGES) {
          expect(pages[id].lsn).toBeLessThanOrEqual(syncedLsn(server.disk));
          const old = redo.findLast((record) => record.page === id && record.start < lsn);
          if (old !== undefined) expect(pages[id].lsn).toBeGreaterThan(old.start);
        }
        expect(lsn).toBeLessThanOrEqual(syncedLsn(server.disk));
      }
    });
  });

  it("データファイルに書くページは、どのステップでも、先にダブルライトファイルに同じコピーがある", async () => {
    await checkEach(() => (before, _, frames) => {
      let earlier = before;
      for (const { server } of frames) {
        for (const id of PAGES) {
          if (server.disk.pages[id] === earlier.disk.pages[id]) continue;
          const copy = earlier.disk.copies.find((one) => one.page === id)?.content;
          expect(copy?.lsn).toBe(server.disk.pages[id].lsn);
          if (!server.disk.pages[id].isTorn) expect(copy?.body).toEqual(server.disk.pages[id].body);
        }
        earlier = server;
      }
    });
  });

  it("コミットは、終わりの LSN まで同期されたとき、かつそのときだけ完了を返す", async () => {
    await checkEach(() => (_, __, frames) => {
      for (const { server } of frames) {
        if (server.memory === undefined) continue;
        for (const { id, state } of server.memory.transactions) {
          if (state !== "waiting" && state !== "committed") continue;
          const all = [...server.disk.redo, ...server.memory.log];
          const end = all.find(({ page: on, change: one }) => on === `undo${id}` && one?.kind === "undo-end");
          expect(state === "committed").toBe(mtrEndOf(all, end as LogRecord) <= syncedLsn(server.disk));
        }
      }
    });
  });

  it("モデルの流れの辺に沿い、モデルにある規則だけを出し、結果は最後のステップにだけ出す", async () => {
    await checkEach(() => (_, __, frames) => {
      expect(missingEdgesIn(flows, frames)).toEqual([]);
      const refs = frames.flatMap(({ rules: shown = [] }) => shown);
      expect(refs.filter((ref) => !isInRules(rules, ref) || ruleTitle(ref.rule) === "")).toEqual([]);
      expect(frames.map(({ result }) => result !== undefined)).toEqual(
        frames.map((_frame, at) => at === frames.length - 1),
      );
    });
  });

  it("確かめたい場面が、どれも 1 回以上出る", async () => {
    // GIVEN 同じ列を毎回作る種
    const seen = new Map<string, number>();
    const count = (scene: string, isSeen: boolean) => seen.set(scene, (seen.get(scene) ?? 0) + (isSeen ? 1 : 0));

    // WHEN
    for (const list of await fc.sample(operations, { numRuns: 1000, seed: 1 })) {
      let starts = 0;
      checkList(list, (before, one, frames) => {
        const server = last(frames);
        const states = server.memory === undefined ? [] : statesOf(server);
        for (const how of ["crash", "torn", 0, 1, 2])
          count(`止め方 ${how}`, server.memory === undefined && server.stop?.how === how);
        starts += one.kind === "start" ? 1 : 0;
        count("2 回目の起動", one.kind === "start" && starts > 1);
        count("破損の修復", rulesOf(frames).includes("repair-from-copy"));
        const hashes = frames.flatMap((frame) => frame.server.memory?.hash ?? []);
        count(
          "適用しないレコード",
          hashes.some(({ fate }) => fate === "skipped"),
        );
        count("捨てた mini-transaction", rulesOf(frames).includes("complete-mini-transaction-only"));
        count("上限を超えたハッシュ", rulesOf(frames).includes("hash-full"));
        count("2 つ以上の復元", one.kind === "start" && states.filter((state) => state === "restored").length > 1);
        const isLeft = before.memory !== undefined && inState(before.memory, "restored").length > 0;
        count("ロールバックを残した正常終了", one.kind === "shutdown" && one.setting !== 0 && isLeft);
        count(
          "飛ばした undo ログレコード",
          frames.some(({ text }) => text?.includes("飛ばす") ?? false),
        );
      });
    }

    // THEN
    expect([...seen].filter(([, times]) => times === 0)).toEqual([]);
    expect(seen.size).toBe(13);
  });
});
