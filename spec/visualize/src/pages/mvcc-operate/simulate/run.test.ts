import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, rules } from "../model-text";
import { judge } from "../read-view";
import { ruleTitle } from "../rule-title";
import { type RowId, ROWS, SEGMENTS, type SessionId, SESSIONS } from "../scale";
import { historyOf, type Level, LEVELS, purgeQueueOf, recordAt, type Server, startServer, versionsOf } from "../server";
import { type Expected, expectedAfter, expectedRead, startExpected } from "../testing/by-rules";
import { after, canRun, type Operation, run } from "./run";
import type { Frame } from "./trace";

const begin = (by: SessionId, level: Level = "REPEATABLE READ"): Operation => ({ by, kind: "begin", level });
const read = (by: SessionId, row: RowId): Operation => ({ by, kind: "read", row });
const update = (by: SessionId, row: RowId, value: number): Operation => ({ by, kind: "update", row, value });
const remove = (by: SessionId, row: RowId): Operation => ({ by, kind: "delete", row });
const insert = (by: SessionId, row: RowId, value: number): Operation => ({ by, kind: "insert", row, value });
const commit = (by: SessionId): Operation => ({ by, kind: "commit" });
const purge: Operation = { kind: "purge" };

const resultOf = (server: Server, operation: Operation) => run(server, operation).at(-1)?.result;
const readText = (row: RowId, value: number | undefined): string =>
  value === undefined ? `行 ${row} は返らない` : `行 ${row} の値 ${value} が返る`;
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ rules: refs = [] }) =>
    refs.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`)),
  );
/** The transactions whose undo logs the frames with the rule are about. */
const logsUnder = (frames: readonly Frame[], rule: string): number[] =>
  frames.flatMap(({ rules: refs = [], focus }) => (refs.some((ref) => ref.rule === rule) ? (focus?.logs ?? []) : []));

const by = fc.constantFrom(...SESSIONS);
const row = fc.constantFrom(...ROWS);
const value = fc.integer({ min: 0, max: 5 });
const operations = fc.array(
  fc.oneof(
    {
      weight: 10,
      arbitrary: fc.record({ by, kind: fc.constant("begin" as const), level: fc.constantFrom(...LEVELS) }),
    },
    { weight: 8, arbitrary: fc.record({ by, kind: fc.constant("read" as const), row }) },
    { weight: 6, arbitrary: fc.record({ by, kind: fc.constant("insert" as const), row, value }) },
    { weight: 5, arbitrary: fc.record({ by, kind: fc.constant("update" as const), row, value }) },
    { weight: 6, arbitrary: fc.record({ by, kind: fc.constant("delete" as const), row }) },
    { weight: 3, arbitrary: fc.record({ by, kind: fc.constant("commit" as const) }) },
    { weight: 4, arbitrary: fc.record({ by, kind: fc.constant("rollback" as const) }) },
    { weight: 3, arbitrary: fc.constant(purge) },
  ),
  { maxLength: 80, size: "max" },
);

type Played = {
  operation: Operation;
  frames: Frame[];
  before: Server;
  now: Server;
  expectedBefore: Expected;
  expected: Expected;
};

function play(list: readonly Operation[]): Played[] {
  const played: Played[] = [];
  let [before, expectedBefore] = [startServer(), startExpected()];
  for (const operation of list) {
    if (!canRun(before, operation)) continue;
    const frames = run(before, operation);
    const now = frames.at(-1)?.server as Server;
    const expected = expectedAfter(expectedBefore, operation);
    played.push({ operation, frames, before, now, expectedBefore, expected });
    [before, expectedBefore] = [now, expected];
  }
  return played;
}

/** Checks each operation of random lists of operations. */
const everyOperation = async (check: (played: Played) => void): Promise<void> =>
  await fc.assert(
    fc.property(operations, (list) => play(list).forEach(check)),
    { numRuns: 1000 },
  );

const has = (rule: string) => (played: Played) => rulesOf(played.frames).includes(rule);
/** A rollback compares by the rule of the visibility too. */
const hasRead = (rule: string) => (played: Played) => played.operation.kind === "read" && has(rule)(played);
const openViews = ({ sessions }: Server): number => SESSIONS.filter((one) => sessions[one]?.view !== undefined).length;
const SCENES: Record<string, (played: Played) => boolean> = {
  "a read goes back over a transaction that was in progress": hasRead("visibility"),
  "a read goes back over a transaction that started after the Read View": hasRead("visibility/rows.2"),
  "a read sees a transaction that ended before an older one did": hasRead("visibility/rows.4"),
  "a read finds no version of a row that was inserted later": has("insert-has-no-previous"),
  "a read goes back over an update": has("previous-version/rows.既存の行の更新"),
  "a read goes back over a delete mark": has("previous-version/rows.削除マーク"),
  "a read goes back over an insertion on a delete mark": has("previous-version/rows.削除マークつきの行の更新"),
  "a read skips a row with a delete mark": has("skip-delete-marked"),
  "a Read View is made before the first change of its transaction": has("rewrite-view-creator"),
  "a read in READ COMMITTED comes after the end of a transaction": ({ operation, before, expectedBefore }) => {
    if (operation.kind !== "read" || before.sessions[operation.by]?.level !== "READ COMMITTED") return false;
    return expectedBefore.ended.size > 1;
  },
  "two Read Views are open": ({ now }) => openViews(now) > 1,
  "the purge stops at the limit": has("purge-limit"),
  "the purge has the next undo log of a segment to read": has("requeue/otherwise"),
  "the purge reads nothing, as a Read View is open": ({ operation, before, now }) =>
    operation.kind === "purge" &&
    openViews(before) > 0 &&
    historyOf(before).length > 0 &&
    historyOf(now).length === historyOf(before).length,
  "the purge copies a Read View of a transaction with an ID": has("purge-view-creator"),
  "the purge skips an undo log without a delete mark": has("skip-log-without-delete-mark"),
  "the purge removes a row": has("clustered-removable/cases.1"),
  "the purge leaves a row that was inserted again": has("clustered-removable/otherwise"),
  "a worker of the purge has nothing to do": has("worker-does-nothing"),
  "the purge adds a thread": (played) =>
    has("adjust-threads/rows.1")(played) && played.now.purgeThreads > played.before.purgeThreads,
  "the purge has every thread of the setting for a longer History List": (played) =>
    has("adjust-threads/rows.1")(played) && played.now.purgeThreads === played.before.purgeThreads,
  "the purge takes a thread away": (played) =>
    has("adjust-threads/rows.2")(played) && played.now.purgeThreads < played.before.purgeThreads,
  "the purge keeps its last thread after work": (played) =>
    has("adjust-threads/rows.2")(played) && played.before.purgeThreads === 1,
  "the purge keeps its threads without work": has("adjust-threads"),
  // The step that removes the row has this rule alone, and the one that compares has the visibility beside it
  "a rollback removes a row put back to a delete mark": ({ frames }) =>
    frames.some(({ rules: refs = [] }) => refs.length === 1 && refs[0].rule === "remove-restored-delete-marked"),
  "a rollback keeps a row put back to a delete mark": ({ operation, before, now }) =>
    operation.kind === "rollback" &&
    ROWS.some((id) => now.rows[id]?.isDeleted && before.rows[id]?.by === before.sessions[operation.by]?.id),
};

describe("run", () => {
  it("reaches every scene in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const lists = await fc.sample(operations, { numRuns: 1000, seed: 1 });

    // WHEN
    const seen = new Set<string>();
    for (const list of lists) {
      for (const played of play(list)) {
        for (const [name, isIn] of Object.entries(SCENES)) if (isIn(played)) seen.add(name);
      }
    }

    // THEN
    expect(Object.keys(SCENES).filter((name) => !seen.has(name))).toEqual([]);
  });

  it("goes back over the versions that a Read View does not see", () => {
    // GIVEN
    const server = after(startServer(), [
      begin("T1"),
      read("T1", 10),
      begin("T2"),
      update("T2", 10, 110),
      update("T2", 10, 120),
      commit("T2"),
    ]);

    // WHEN
    const frames = run(server, read("T1", 10));

    // THEN
    expect(frames.at(-1)?.result).toBe("行 10 の値 100 が返る");
    expect(rulesOf(frames).filter((rule) => rule.startsWith("visibility"))).toEqual([
      "visibility/rows.2",
      "visibility/rows.2",
      "visibility/rows.1",
    ]);
  });

  it("sees the own changes from a Read View made before the first of them", () => {
    // GIVEN
    const server = after(startServer(), [begin("T1"), read("T1", 10), update("T1", 10, 110)]);

    // WHEN
    const result = resultOf(server, read("T1", 10));

    // THEN
    expect(server.sessions.T1?.view).toEqual({
      creator: 101,
      visibleBelow: 101,
      hiddenFrom: 101,
      active: [],
      numberLimit: 101,
    });
    expect(result).toBe("行 10 の値 110 が返る");
  });

  it("gives a worker the first record of an undo log and the delete marks alone", () => {
    // GIVEN
    const changes = [
      update("T1", 10, 110),
      update("T1", 10, 120),
      remove("T1", 20),
      update("T1", 10, 130),
      remove("T1", 30),
    ];
    const server = after(startServer(), [begin("T1"), ...changes, commit("T1")]);

    // WHEN
    const frames = run(server, purge);

    // THEN
    expect(frames.find(({ rules: refs }) => refs?.[0]?.rule === "collect")?.note).toBe(
      [0, 2, 4].map((no) => `トランザクション 101 の undo ログレコード ${no}`).join("、"),
    );
    expect(frames.at(-1)?.result).toBe("1 件の undo ログを読み終え、2 件のレコードを消した");
  });

  it("keeps a row put back to a delete mark that a Read View may not see yet", () => {
    // GIVEN
    const deleted = [begin("T2"), remove("T2", 20), commit("T2"), begin("T3"), insert("T3", 20, 220)];
    const servers = [[...deleted], [begin("T1"), read("T1", 10), ...deleted, purge], [...deleted, purge]];

    // WHEN
    const rows = servers.map((list) => after(startServer(), [...list, { by: "T3", kind: "rollback" }]).rows[20]);

    // THEN
    expect(rows.map((one) => one?.isDeleted)).toEqual([true, true, undefined]);
  });

  it("takes the transaction that made the copied Read View for one in progress", () => {
    // GIVEN
    const server = after(startServer(), [begin("T1"), update("T1", 10, 110), read("T1", 10)]);

    // WHEN
    const { purgeView } = after(server, [purge]);

    // THEN
    expect(server.sessions.T1?.view?.active).toEqual([]);
    expect(purgeView).toEqual({ creator: 0, visibleBelow: 101, hiddenFrom: 102, active: [101], numberLimit: 102 });
  });

  it("shows for the Read View of the purge the rules of the case that it is in", () => {
    // GIVEN
    const lists = [[], [begin("T1"), read("T1", 10)], [begin("T1"), update("T1", 10, 110), read("T1", 10)]];

    // WHEN
    const shown = lists.map((list) => rulesOf(run(after(startServer(), list), purge).slice(1, 2)));

    // THEN
    expect(shown).toEqual([["purge-view-without-open-view"], ["purge-view"], ["purge-view", "purge-view-creator"]]);
  });

  it("takes a thread of the purge away after work under a History List no longer, and adds one for a longer one", () => {
    // GIVEN rounds after one committed update, after another, after two more, and after nothing
    const changed = (value: number) => [begin("T1"), update("T1", 10, value), commit("T1")];
    const lists = [changed(1), [purge, ...changed(2)], [purge, ...changed(3), ...changed(4)], [purge]];

    // WHEN
    const rounds = lists.map((_, at) => run(after(startServer(), lists.slice(0, at + 1).flat()), purge));

    // THEN
    expect(rounds.map((frames) => frames.at(-1)?.server.purgeThreads)).toEqual([4, 3, 4, 4]);
    expect(rounds.map(([first]) => rulesOf([first]).join(" "))).toEqual([
      "adjust-threads/rows.1 purge-threads-default/rows.それより多い",
      "adjust-threads/rows.2",
      "adjust-threads/rows.1 purge-threads-default/rows.それより多い",
      "adjust-threads",
    ]);
    expect(rounds.map(([first]) => first.note)).toEqual([
      "最初の回は、設定の数の 4 本から増減し、History List の長さを 0 件と比べる。History List の undo ログは 1 件で、0 件より多い。使うスレッドは設定の数の 4 本に達しているので、増やさない",
      "History List の undo ログは 1 件で、前の回を始めたときの 1 件より多くない。前の回の後にサーバーに処理があったので、使うスレッドを 1 本減らして、3 本にする",
      "History List の undo ログは 2 件で、前の回を始めたときの 1 件より多い。使うスレッドを 1 本増やして、4 本にする",
      "History List の undo ログは 0 件で、前の回を始めたときの 2 件より多くない。前の回の後にサーバーに処理が無かったので、使うスレッドは 4 本のまま",
    ]);
  });

  it("keeps the last thread of the purge after work", () => {
    // GIVEN one committed update before each of five rounds
    const list = [1, 2, 3, 4, 5].flatMap((value) => [begin("T1"), update("T1", 10, value), commit("T1"), purge]);

    // WHEN
    const rounds = [4, 8, 12, 16, 20].map((at) => run(after(startServer(), list.slice(0, at - 1)), purge));

    // THEN
    expect(rounds.map((frames) => frames.at(-1)?.server.purgeThreads)).toEqual([4, 3, 2, 1, 1]);
    expect(rounds.at(-1)?.[0].note).toBe(
      "History List の undo ログは 1 件で、前の回を始めたときの 1 件より多くない。前の回の後にサーバーに処理があったが、使うスレッドは 1 本なので、減らさない",
    );
  });

  it("uses in each round of the purge the threads that the History List and the work of the server give", () => {
    return everyOperation(({ operation, frames, before, now, expectedBefore, expected }) => {
      // GIVEN
      if (operation.kind !== "purge") {
        expect(now.purgeThreads).toBe(before.purgeThreads);
        return;
      }
      const isLonger = expectedBefore.history.length > expectedBefore.measured;

      // WHEN
      const [first] = frames;

      // THEN
      expect(now.purgeThreads).toBe(expected.threads);
      expect(rulesOf([first])[0]).toBe(
        isLonger ? "adjust-threads/rows.1" : expectedBefore.hasWork ? "adjust-threads/rows.2" : "adjust-threads",
      );
      expect(frames.find(({ rules: refs }) => refs?.[0]?.rule === "collect")?.text ?? "").toMatch(
        new RegExp(`^$|この回に使う ${expected.threads} 本のスレッドに分ける$`),
      );
    });
  });

  it("returns what was committed when the Read View was made, under the own changes", () => {
    return everyOperation(({ operation, frames, expectedBefore }) => {
      // GIVEN
      if (operation.kind !== "read") return;

      // WHEN
      const result = frames.at(-1)?.result;

      // THEN
      expect(result).toBe(readText(operation.row, expectedRead(expectedBefore, operation.by, operation.row)));
    });
  });

  it("returns the same from a Read View before and after the operations of others and the purge", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      const others = SESSIONS.filter((one) => operation.kind === "purge" || one !== operation.by);
      const reads = others
        .filter((one) => before.sessions[one]?.view !== undefined)
        .flatMap((one) => ROWS.map((id) => read(one, id)));

      // WHEN
      const results = reads.map((one) => resultOf(now, one));

      // THEN
      expect(results).toEqual(reads.map((one) => resultOf(before, one)));
    });
  });

  it("keeps a Read View from the first read to the end in REPEATABLE READ, and none after a read in READ COMMITTED", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind === "purge") return;
      const { by: session } = operation;
      const [old, transaction] = [before.sessions[session], now.sessions[session]];
      if (transaction === undefined) return;

      // WHEN
      const hasView = transaction.view !== undefined;

      // THEN
      const isRepeatable = transaction.level === "REPEATABLE READ";
      expect(hasView).toBe(isRepeatable && (old?.view !== undefined || operation.kind === "read"));
      if (old?.view !== undefined) expect(transaction.view).toEqual({ ...old.view, creator: transaction.id });
    });
  });

  it("sees the transactions that had ended when the Read View was made, and its own", () => {
    return everyOperation(({ now, expected }) => {
      for (const [session, { snapshot, id: own }] of expected.sessions) {
        // GIVEN
        const view = now.sessions[session]?.view;
        expect(view === undefined).toBe(snapshot === undefined);
        if (view === undefined || snapshot === undefined) continue;
        const running = [...expected.sessions.values()].flatMap(({ id }) => (id === 0 ? [] : [id]));

        // WHEN
        const ids = [...expected.ended, ...running];
        const seen = ids.filter((id) => judge(view, id).isVisible);

        // THEN
        expect(seen).toEqual(ids.filter((id) => snapshot.ended.has(id) || id === own));
        expect(view.active).not.toContain(own);
        expect(view.visibleBelow).toBe(Math.min(view.hiddenFrom, ...view.active));
        expect([view.hiddenFrom, view.numberLimit]).toEqual([snapshot.counter, snapshot.counter]);
      }
    });
  });

  it("has the rows, the History Lists and the counter that the rules call for", () => {
    return everyOperation(({ now, expected }) => {
      // WHEN
      const rows = ROWS.flatMap((id) => {
        const one = now.rows[id];
        return one === undefined ? [] : [[id, { value: one.value, isDeleted: one.isDeleted, by: one.by }]];
      });
      const history = SEGMENTS.map((segment) => historyOf(now, segment).map(({ number, by: id }) => [number, id]));

      // THEN
      expect(rows).toEqual([...expected.rows].sort(([one], [other]) => one - other));
      expect(history).toEqual(
        SEGMENTS.map((id) => expected.history.filter((log) => log.segment === id).map((log) => [log.number, log.by])),
      );
      expect(now.counter).toBe(expected.counter);
    });
  });

  it("reads in the purge every undo log under the limit, from the smallest transaction number, and no other", () => {
    return everyOperation(({ operation, frames, expectedBefore, expected }) => {
      // GIVEN
      if (operation.kind !== "purge") return;
      const { history } = expectedBefore;
      const limit = expected.purged.counter;

      // WHEN
      const readLogs = logsUnder(frames, "purge-order");
      const skipped = logsUnder(frames, "skip-log-without-delete-mark");

      // THEN
      const below = history.filter(({ number }) => number < limit);
      expect(readLogs).toEqual(below.map(({ by: id }) => id));
      expect(skipped).toEqual(below.filter(({ hasDelete }) => !hasDelete).map(({ by: id }) => id));
      expect(logsUnder(frames, "purge-limit")).toEqual(
        history.slice(below.length, below.length + 1).map((log) => log.by),
      );
    });
  });

  it("has in the queue of the purge each rollback segment with an undo log to read, by its oldest one", () => {
    return everyOperation(({ frames, expectedBefore, now, expected }) => {
      // GIVEN the undo logs that the purge has not read at each step that reads one, and after the operation
      const steps = frames.filter(({ rules: refs = [] }) => refs.some(({ rule }) => rule === "read-oldest"));
      const unread = [...steps.map((_, at) => expectedBefore.history.slice(at)), expected.history];

      // WHEN
      const queues = [...steps.map(({ server }) => server), now].map(purgeQueueOf);

      // THEN
      expect(queues).toEqual(
        unread.map((logs) =>
          SEGMENTS.flatMap((segment) => {
            const oldest = logs.find((log) => log.segment === segment);
            return oldest === undefined ? [] : [{ segment, number: oldest.number }];
          }).toSorted((one, other) => one.number - other.number),
        ),
      );
    });
  });

  it("names the next undo log of a History List with three, and not the newest one", () => {
    // GIVEN the transaction numbers 102, 106 and 110 in the History List of the first rollback segment
    const ended = [1, 2, 3, 4, 5].flatMap((value) => [begin("T1"), update("T1", 10, value), commit("T1")]);

    // WHEN
    const [, , first] = run(after(startServer(), ended), purge);

    // THEN
    expect(first.note).toContain("次に古いトランザクション番号 106 で、列に戻す");
  });

  it("sets the position of the purge over the undo logs that it read, and not over the limit", () => {
    return everyOperation(({ operation, frames, expectedBefore, expected }) => {
      // GIVEN
      if (operation.kind !== "purge") return;
      const limit = expected.purged.counter;
      const numbers = expectedBefore.history.map(({ number }) => number).filter((number) => number < limit);
      if (numbers.length === 0) return;

      // WHEN
      const position = Number(/位置のトランザクション番号は (\d+)/.exec(frames.at(-1)?.note ?? "")?.[1]);

      // THEN
      expect(position).toBeGreaterThan(Math.max(...numbers));
      expect(position).toBeLessThanOrEqual(limit);
    });
  });

  it("says that it removes a row at the step that removes it, and at no other", () => {
    return everyOperation(({ frames, before }) => {
      // GIVEN
      const servers = [before, ...frames.map(({ server }) => server)];

      // WHEN
      const said = frames.map(({ text }) => Number(/^行 (\d+) のレコードを消す$/.exec(text ?? "")?.[1] ?? 0));

      // THEN
      const removed = frames.map(
        ({ server }, at) =>
          ROWS.find((id) => servers[at]?.rows[id] !== undefined && server.rows[id] === undefined) ?? 0,
      );
      expect(said).toEqual(removed);
    });
  });

  it("changes a row after the step that writes its undo log record", () => {
    return everyOperation(({ operation, frames, before }) => {
      // GIVEN
      if (operation.kind !== "insert" && operation.kind !== "update" && operation.kind !== "delete") return;
      const old = before.rows[operation.row];

      // WHEN
      const at = frames.findIndex(({ server }) => server.rows[operation.row] !== old);

      // THEN
      const [earlier, pointer] = [frames[at - 1]?.server, frames[at]?.server.rows[operation.row]?.pointer];
      expect(earlier && pointer && recordAt(earlier, pointer)).toBeDefined();
    });
  });

  it("leaves no undo log record of a transaction that it rolled back", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "rollback") return;
      const id = before.sessions[operation.by]?.id;

      // WHEN
      const records = now.logs.filter((log) => log.by === id).flatMap((log) => log.records);

      // THEN
      expect(records).toEqual([]);
    });
  });

  it("leaves nothing for the purge once every transaction has ended", async () => {
    await fc.assert(
      fc.property(operations, (list) => {
        // GIVEN
        const server = after(startServer(), [...list, ...SESSIONS.map(commit)]);

        // WHEN
        const now = after(server, [purge]);

        // THEN
        expect(now.logs).toEqual([]);
        expect(ROWS.filter((id) => now.rows[id]?.isDeleted)).toEqual([]);
        expect(ROWS.flatMap((id) => versionsOf(now, id).versions.slice(1))).toEqual([]);
      }),
      { numRuns: 1000 },
    );
  });

  it("shows only what the model has, and the result at the last step alone", () => {
    return everyOperation(({ frames }) => {
      // GIVEN
      const refs = frames.flatMap(({ rules: shown = [] }) => shown);

      // WHEN
      const unknown = refs.filter((ref) => !isInRules(rules, ref) || ruleTitle(ref.rule) === "");

      // THEN
      expect(unknown).toEqual([]);
      expect(missingEdgesIn(flows, frames)).toEqual([]);
      expect(frames.map(({ result }) => result !== undefined)).toEqual(frames.map((_, at) => at === frames.length - 1));
    });
  });

  it("runs every example", () => {
    // GIVEN
    const list = examples;

    // WHEN
    const results = list.map(({ server, operation }) => resultOf(server, operation));

    // THEN
    expect(results).toEqual([
      "行 10 の値 100 が返る",
      "行 10 の値 100 が返る",
      "行 10 の値 110 が返る",
      "行 40 は返らない",
      "1 件の undo ログを読み終え、0 件のレコードを消した",
      "2 件の undo ログを読み終え、1 件のレコードを消した",
      "1 件の undo ログを読み終え、0 件のレコードを消した",
      "1 件の undo ログを読み終え、0 件のレコードを消した",
      "2 件の undo ログを読み終え、0 件のレコードを消した",
      "トランザクション 103 が変えた行が、すべて変更前に戻った",
    ]);
  });

  it("shows at each step of the examples the rules that the step follows", () => {
    // GIVEN
    const older = "previous-version/rows.既存の行の更新 previous-version-from-copy restore-system-columns";
    const cleaning = "truncate-at-position position-limit truncate-history/rows.位置より小さい";
    const atSetting = "adjust-threads/rows.1 purge-threads-default/rows.それより多い";
    const expected = {
      "最初の Consistent Read で Read View を作る": [
        "view-creation/rows.REPEATABLE READ copy-ids",
        "visibility",
        older,
        "visibility/rows.1",
        "",
      ],
      "REPEATABLE READ で読み直す": ["visibility/rows.2", older, "visibility/rows.2", older, "visibility/rows.1", ""],
      "READ COMMITTED で読み直す": [
        "view-creation/rows.READ COMMITTED copy-ids",
        "visibility/rows.1",
        "",
        "close-view-at-statement-end",
      ],
      後から挿入された行を読む: ["visibility/rows.2", "insert-pointer-ends insert-has-no-previous"],
      "Read View が残っている間のパージ": [
        atSetting,
        "purge-view",
        "purge-order read-oldest skip-log-without-delete-mark requeue/otherwise",
        "purge-limit",
        "",
        cleaning,
      ],
      削除した行を消すパージ: [
        atSetting,
        "purge-view-without-open-view",
        "purge-order read-oldest records-to-purge requeue/cases.1",
        "purge-order read-oldest skip-log-without-delete-mark requeue/cases.1",
        "collect coordinator-removes",
        "worker-does-nothing needs-purge",
        "clustered-removable/cases.1 worker-removes",
        cleaning,
      ],
      同じ主キーで挿入し直した行のパージ: [
        atSetting,
        "purge-view-without-open-view",
        "purge-order read-oldest records-to-purge requeue/cases.1",
        "collect coordinator-removes",
        "clustered-removable/otherwise worker-removes",
        cleaning,
      ],
      使うスレッドを減らすパージ: [
        "adjust-threads/rows.2",
        "purge-view-without-open-view",
        "purge-order read-oldest skip-log-without-delete-mark requeue/cases.1",
        "",
        cleaning,
      ],
      使うスレッドを増やすパージ: [
        atSetting,
        "purge-view-without-open-view",
        "purge-order read-oldest skip-log-without-delete-mark requeue/cases.1",
        "purge-order read-oldest skip-log-without-delete-mark requeue/cases.1",
        "",
        cleaning,
      ],
      削除マークつきに戻した行を消すロールバック: [
        "rollback-actions/rows.削除マークつきの行の更新",
        "remove-restored-delete-marked visibility/rows.1",
        "remove-restored-delete-marked",
        "number-timing rollback-ends-as-commit enqueue-on-commit",
        "whole-rollback-end",
      ],
    };

    // WHEN
    const shown = examples.map(({ title, server, operation }) => [
      title,
      run(server, operation).map((frame) => rulesOf([frame]).join(" ")),
    ]);

    // THEN
    expect(Object.fromEntries(shown)).toEqual(expected);
  });

  it("shows the rules of the changes, of the ends of a transaction, and of a purge without an undo log", () => {
    // GIVEN
    const rollback: Operation = { by: "T1", kind: "rollback" };
    const deleted = [begin("T2"), remove("T2", 20), commit("T2")];
    const first = [...deleted, begin("T3"), begin("T1"), update("T1", 10, 110), commit("T1")];
    const lists: [Operation[], Operation][] = [
      [[], begin("T1")],
      [[], begin("T1", "READ COMMITTED")],
      [[begin("T1")], insert("T1", 40, 400)],
      [[begin("T1"), read("T1", 10)], update("T1", 10, 110)],
      [[...deleted, begin("T1")], insert("T1", 20, 220)],
      [[begin("T1"), update("T1", 10, 110)], commit("T1")],
      [[...first, update("T3", 30, 310)], commit("T3")],
      [[begin("T1"), update("T1", 10, 110), begin("T2"), update("T2", 20, 210), commit("T1")], commit("T2")],
      [[begin("T1")], commit("T1")],
      [[begin("T1"), insert("T1", 40, 4), update("T1", 10, 110), remove("T1", 10)], rollback],
      [[begin("T1")], rollback],
      [[begin("T1"), remove("T1", 10)], read("T1", 10)],
      [
        [begin("T2"), update("T2", 10, 110), begin("T3"), update("T3", 20, 210), commit("T3"), begin("T1")],
        read("T1", 20),
      ],
      [[], purge],
    ];

    // WHEN
    const shown = lists.map(([list, operation]) =>
      run(after(startServer(), list), operation).map((frame) => rulesOf([frame]).join(" ")),
    );

    // THEN
    const changed = ["log-by-operation/rows.更新と削除マーク", "record-system-columns"];
    const overDeleted = "log-by-operation/rows.更新と削除マーク log-of-insert-over-delete-marked";
    expect(shown).toEqual([
      ["view-creation/rows.REPEATABLE READ"],
      ["view-creation/rows.READ COMMITTED"],
      ["switch-steps", "log-by-operation/rows.挿入", "record-system-columns"],
      ["switch-steps rewrite-view-creator", ...changed],
      ["switch-steps", overDeleted, "record-system-columns"],
      ["number-timing to-history-on-commit enqueue-on-commit", ""],
      ["number-timing to-history-on-commit", ""],
      ["number-timing to-history-on-commit enqueue-on-commit", ""],
      ["commit-without-write"],
      [
        "rollback-actions/rows.削除マーク",
        "rollback-actions/rows.既存の行の更新",
        "rollback-actions/rows.挿入",
        "number-timing rollback-ends-as-commit enqueue-on-commit",
        "whole-rollback-end",
      ],
      ["commit-without-write"],
      ["view-creation/rows.REPEATABLE READ copy-ids creator-not-in-list", "visibility/rows.1", "skip-delete-marked"],
      ["view-creation/rows.REPEATABLE READ copy-ids", "visibility/rows.4", ""],
      ["adjust-threads purge-threads-default/rows.それより多い", "purge-view-without-open-view", "", "", ""],
    ]);
  });

  it("does nothing for an operation that cannot run", () => {
    // GIVEN
    const server = after(startServer(), [begin("T1"), update("T1", 10, 110), begin("T2")]);

    // WHEN
    const frames = [
      run(server, update("T2", 10, 120)),
      run(server, update("T1", 10, 110)),
      run(server, insert("T1", 10, 1)),
      run(server, remove("T1", 40)),
      run(server, begin("T1")),
      run(server, read("T3", 10)),
      run(server, commit("T3")),
    ];

    // THEN
    expect(frames).toEqual([[], [], [], [], [], [], []]);
  });
});
