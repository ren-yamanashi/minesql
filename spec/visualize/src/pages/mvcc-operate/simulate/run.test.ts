import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, rules } from "../model-text";
import { judge } from "../read-view";
import { ruleTitle } from "../rule-title";
import { type RowId, ROWS, SEGMENTS, type SessionId, SESSIONS } from "../scale";
import { historyOf, type Level, LEVELS, type Server, startServer, versionsOf } from "../server";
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
      weight: 5,
      arbitrary: fc.record({ by, kind: fc.constant("begin" as const), level: fc.constantFrom(...LEVELS) }),
    },
    { weight: 4, arbitrary: fc.record({ by, kind: fc.constant("read" as const), row }) },
    { weight: 4, arbitrary: fc.record({ by, kind: fc.constant("insert" as const), row, value }) },
    { weight: 5, arbitrary: fc.record({ by, kind: fc.constant("update" as const), row, value }) },
    { weight: 4, arbitrary: fc.record({ by, kind: fc.constant("delete" as const), row }) },
    { weight: 3, arbitrary: fc.record({ by, kind: fc.constant("commit" as const) }) },
    { weight: 2, arbitrary: fc.record({ by, kind: fc.constant("rollback" as const) }) },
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

describe("run", () => {
  it("goes back over the versions that a Read View does not see", () => {
    // GIVEN
    const server = after(startServer(), [
      begin("A"),
      read("A", 1),
      begin("B"),
      update("B", 1, 11),
      update("B", 1, 12),
      commit("B"),
    ]);

    // WHEN
    const frames = run(server, read("A", 1));

    // THEN
    expect(frames.at(-1)?.result).toBe("行 1 の値 10 が返る");
    expect(rulesOf(frames).filter((rule) => rule.startsWith("visibility"))).toEqual([
      "visibility/rows.2",
      "visibility/rows.2",
      "visibility/rows.1",
    ]);
  });

  it("sees the own changes from a Read View made before the first of them", () => {
    // GIVEN
    const server = after(startServer(), [begin("A"), read("A", 1), update("A", 1, 11)]);

    // WHEN
    const result = resultOf(server, read("A", 1));

    // THEN
    expect(server.sessions.A?.view).toEqual({
      creator: 10,
      visibleBelow: 10,
      hiddenFrom: 10,
      active: [],
      numberLimit: 10,
    });
    expect(result).toBe("行 1 の値 11 が返る");
  });

  it("gives a worker the first record of an undo log and the delete marks alone", () => {
    // GIVEN
    const changes = [update("A", 1, 11), update("A", 1, 12), remove("A", 2), update("A", 1, 13), remove("A", 3)];
    const server = after(startServer(), [begin("A"), ...changes, commit("A")]);

    // WHEN
    const frames = run(server, purge);

    // THEN
    expect(frames.find(({ rules: refs }) => refs?.[0]?.rule === "collect")?.note).toBe(
      "トランザクション 10 の番号 0、トランザクション 10 の番号 2、トランザクション 10 の番号 4",
    );
    expect(frames.at(-1)?.result).toBe("1 件の undo ログを読み終え、2 件のレコードを消した");
  });

  it("keeps a row put back to a delete mark that a Read View may not see yet", () => {
    // GIVEN
    const deleted = [begin("B"), remove("B", 2), commit("B"), begin("C"), insert("C", 2, 22)];
    const servers = [[...deleted], [begin("A"), read("A", 1), ...deleted, purge], [...deleted, purge]];

    // WHEN
    const rows = servers.map((list) => after(startServer(), [...list, { by: "C", kind: "rollback" }]).rows[2]);

    // THEN
    expect(rows.map((one) => one?.isDeleted)).toEqual([true, true, undefined]);
  });

  it("takes the transaction that made the copied Read View for one in progress", () => {
    // GIVEN
    const server = after(startServer(), [begin("A"), update("A", 1, 11), read("A", 1)]);

    // WHEN
    const { purgeView } = after(server, [purge]);

    // THEN
    expect(server.sessions.A?.view?.active).toEqual([]);
    expect(purgeView).toEqual({ creator: 0, visibleBelow: 10, hiddenFrom: 11, active: [10], numberLimit: 11 });
  });

  it("shows for the Read View of the purge the rules of the case that it is in", () => {
    // GIVEN
    const lists = [[], [begin("A"), read("A", 1)], [begin("A"), update("A", 1, 11), read("A", 1)]];

    // WHEN
    const shown = lists.map((list) => rulesOf(run(after(startServer(), list), purge).slice(0, 1)));

    // THEN
    expect(shown).toEqual([["purge-view-without-open-view"], ["purge-view"], ["purge-view", "purge-view-creator"]]);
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
      "行 1 の値 10 が返る",
      "行 1 の値 10 が返る",
      "行 1 の値 11 が返る",
      "行 4 は返らない",
      "1 件の undo ログを読み終え、0 件のレコードを消した",
      "2 件の undo ログを読み終え、1 件のレコードを消した",
      "1 件の undo ログを読み終え、0 件のレコードを消した",
      "トランザクション 12 が変えた行が、すべて変更前に戻った",
    ]);
  });

  it("does nothing for an operation that cannot run", () => {
    // GIVEN
    const server = after(startServer(), [begin("A"), update("A", 1, 11), begin("B")]);

    // WHEN
    const frames = [
      run(server, update("B", 1, 12)),
      run(server, update("A", 1, 11)),
      run(server, insert("A", 1, 1)),
      run(server, remove("A", 4)),
      run(server, begin("A")),
      run(server, read("C", 1)),
      run(server, commit("C")),
    ];

    // THEN
    expect(frames).toEqual([[], [], [], [], [], [], []]);
  });
});
