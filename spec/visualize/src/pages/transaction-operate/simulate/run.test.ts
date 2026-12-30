import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, rules } from "../model-text";
import { ruleTitle } from "../rule-title";
import { FIRST_VALUE, MAX_RECORDS, type Name, NAMES, ROWS } from "../scale";
import { isEnding, type Mode, sees, type Server, startServer } from "../server";
import { everyOperation, moves, play } from "../testing/play";
import { after, canRun, type Operation, run, runAll } from "./run";
import type { Frame } from "./trace";

const begin = (by: Name): Operation => ({ by, kind: "begin" });
const read = (by: Name, row: number, mode?: Mode): Operation => ({
  by,
  kind: "statement",
  statement: { kind: "read", row, mode },
});
const change = (by: Name, kind: "update" | "insert", row: number): Operation => ({
  by,
  kind: "statement",
  statement: { kind, row },
});
const goOn = (by: Name): Operation => ({ by, kind: "continue" });
const end = (by: Name): Operation => ({ by, kind: "end-statement" });
const undo = (by: Name): Operation => ({ by, kind: "undo-statement" });
const commit = (by: Name, count = 1): Operation[] => Array.from({ length: count }, () => ({ by, kind: "commit" }));
const rollBack = (by: Name, count = 1): Operation[] => Array.from({ length: count }, () => ({ by, kind: "rollback" }));

/** The rules of each step, in the order in which the step shows them. */
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.map(({ rules: shown }) =>
    shown.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`)).join(" "),
  );

/** The steps of the operations on the server that the ones before leave. Each of them has to run. */
function framesOf(before: readonly Operation[], list: readonly Operation[]): Frame[] {
  let server = startServer();
  return [...before, ...list].flatMap((operation, at) => {
    const frames = run(server, operation);
    if (frames.length === 0) throw new Error(`cannot run ${JSON.stringify(operation)}`);
    server = frames.at(-1)!.server;
    return at < before.length ? [] : frames;
  });
}

const serverAfter = (list: readonly Operation[]): Server => framesOf([], list).at(-1)!.server;
const hasDone = ({ transactions }: Server, name: Name, step: string): boolean => {
  const { ending } = transactions[name];
  return ending?.steps.slice(0, ending.done).some((one) => one === step) ?? false;
};

describe("run", () => {
  it("has the counter and the lists that the rules call for", () => {
    return everyOperation(({ now, expected }) => {
      // THEN
      expect([now.counter, now.page, now.numberLimit]).toEqual([expected.counter, expected.page, expected.limit]);
      expect(now.ids).toEqual(expected.ids());
      expect(now.table).toEqual(expected.table().map(({ id, name }) => ({ id, name })));
      expect(now.numbers).toEqual(expected.numbers().map(({ number, name }) => ({ number, name })));
    });
  });

  it("has the transactions and the Read Views that the rules call for", () => {
    return everyOperation(({ now, expected }) => {
      for (const name of NAMES) {
        // GIVEN
        const known = expected.of(name);
        const state = expected.state(name);

        // WHEN
        const { id, number, undo: records, savepoint, view, statement, isInBegin, ...one } = now.transactions[name];

        // THEN
        expect([name, one.state]).toEqual([name, state]);
        expect(isInBegin).toBe(expected.begun.has(name));
        expect(view).toEqual(known?.view);
        expect(statement).toEqual(known?.open);
        if (state === "not-started") {
          expect([id, number, records, savepoint, one.next]).toEqual([0, undefined, [], 0, 0]);
          continue;
        }
        expect([id, number, records, one.next]).toEqual([known?.id, known?.number, known?.changes, records.length]);
        if (known?.end === undefined) expect(savepoint).toBe(known?.savepoint);
      }
    });
  });

  it("has the rows, the row locks and the waits that the rules call for", () => {
    return everyOperation(({ now, expected }) => {
      // GIVEN
      const { waiting, granted } = expected.locks;

      // WHEN
      const newest = Object.fromEntries(ROWS.map((row) => [row, now.rows[row][0]]));

      // THEN
      expect(newest).toEqual(expected.rows());
      expect(now.nextRow).toBe(Math.max(...ROWS) + 1 + expected.inserted);
      expect(now.waiting).toEqual(waiting.map(({ name, mode }) => ({ name, mode })));
      for (const name of NAMES) {
        const { locks, wait } = now.transactions[name];
        const rowLocks = locks.filter(({ kind }) => kind !== "implicit").map(({ row, kind }) => `${row} ${kind}`);
        expect(rowLocks.sort()).toEqual(expected.locks.of(name));
        const isWaiting = waiting.some((one) => one.name === name);
        expect(wait).toBe(isWaiting ? "waiting" : granted.includes(name) ? "granted" : undefined);
      }
    });
  });

  it("protects an inserted record by an implicit lock while the transaction is in the table", () => {
    return everyOperation(({ now }) => {
      for (const name of NAMES) {
        // GIVEN
        const { undo: records, locks } = now.transactions[name];
        const inserted = records.filter(({ kind }) => kind === "insert").map(({ row }) => row);

        // WHEN
        const implicit = locks.filter(({ kind }) => kind === "implicit").map(({ row }) => row);

        // THEN
        expect(implicit).toEqual(now.table.some((one) => one.name === name) ? inserted : []);
      }
    });
  });

  it("has in the array only the read-write transactions that have not left it, from the smallest ID", () => {
    return everyOperation(({ now }) => {
      // WHEN
      const active = NAMES.filter((name) => now.transactions[name].id > 0 && !hasDone(now, name, "leave-ids"));

      // THEN
      expect(now.ids).toEqual(active.map((name) => now.transactions[name].id).sort((one, other) => one - other));
    });
  });

  it("gives out every ID and every number once, from the smallest", () => {
    return everyOperation(({ now }) => {
      // WHEN
      const values = now.given.map(({ value }) => value);

      // THEN
      expect(values).toEqual(values.map((_, at) => FIRST_VALUE + at));
    });
  });

  it("keeps a read-only transaction out of the lists, and ends it without the redo log", () => {
    return everyOperation(({ operation, now, frames }) => {
      for (const name of NAMES) {
        // GIVEN
        const { id, state, ending } = now.transactions[name];
        if (state === "not-started" || id !== 0) continue;

        // THEN
        if (name === operation.by) expect(frames.flatMap(({ path }) => path)).toEqual([]);
        expect(now.table.some((one) => one.name === name)).toBe(false);
        expect(now.numbers.some((one) => one.name === name)).toBe(false);
        expect(ending?.steps ?? []).not.toContain("commit-mini-transaction");
        expect(ending?.steps ?? []).not.toContain("sync-redo");
      }
    });
  });

  it("has every number that a Read View does not see at or above the limit of the Read View", async () => {
    await fc.assert(
      fc.property(moves, (list) => {
        // GIVEN
        const numberOf = new Map<number, number>();
        play(list, ({ frames, now }) => {
          for (const { server } of frames) {
            for (const { id, number } of Object.values(server.transactions)) {
              if (number !== undefined) numberOf.set(id, number);
            }
          }

          for (const { view } of Object.values(now.transactions)) {
            if (view === undefined) continue;
            // WHEN
            const hidden = [...numberOf].filter(([id]) => !sees(view, id)).map(([, number]) => number);

            // THEN
            expect(hidden.filter((number) => number < view.numberLimit)).toEqual([]);
          }
        });
      }),
      { numRuns: 1000 },
    );
  });

  it("reads the same version of a row as long as the Read View is open, but for its own changes", async () => {
    await fc.assert(
      fc.property(moves, (list) => {
        // GIVEN
        const seen = new Map<string, string>();
        play(list, ({ operation, frames, now }) => {
          for (const name of NAMES) {
            if (now.transactions[name].view !== undefined) continue;
            for (const row of ROWS) seen.delete(`${name} ${row}`);
          }
          if (operation.kind !== "statement") return;
          const { by, statement } = operation;
          const key = `${by} ${statement.row}`;
          if (statement.kind === "update") seen.delete(key);
          if (statement.kind !== "read" || statement.mode !== undefined) return;
          const isOwn = now.transactions[by].undo.some(({ row }) => row === statement.row);

          // WHEN
          const result = frames.at(-1)!.result ?? "";

          // THEN
          if (isOwn) expect(result).toContain(`(ID ${now.transactions[by].id} `);
          else expect(result).toBe(seen.get(key) ?? result);
          if (!isOwn) seen.set(key, result);
        });
      }),
      { numRuns: 1000 },
    );
  });

  it("undoes a statement alone down to the savepoint, and keeps the locks and the state", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "undo-statement" || !before.transactions[operation.by].isInBegin) return;
      const { savepoint, locks } = before.transactions[operation.by];

      // WHEN
      const undone = now.transactions[operation.by];

      // THEN
      expect([undone.next, undone.savepoint, undone.state]).toEqual([savepoint, savepoint, "active"]);
      expect(undone.locks.map(({ row }) => row)).toEqual(locks.map(({ row }) => row));
      expect(undone.locks.every(({ kind }, at) => kind === locks[at].kind || locks[at].kind === "implicit")).toBe(true);
    });
  });

  it("has a transaction out of every list when it releases its row locks, and before the redo log is on the disk", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "commit" && operation.kind !== "rollback") return;
      const { by } = operation;
      if (hasDone(before, by, "release-locks") || !hasDone(now, by, "release-locks")) return;

      // THEN
      expect(now.table.some(({ name }) => name === by)).toBe(false);
      expect(now.numbers.some(({ name }) => name === by)).toBe(false);
      expect(now.ids).not.toContain(before.transactions[by].id);
      expect(now.transactions[by].state).toBe("committed");
      expect(now.transactions[by].locks).toEqual([]);
      expect(hasDone(now, by, "sync-redo")).toBe(false);
    });
  });

  it("goes through the steps of the flow of a commit in their order", async () => {
    await fc.assert(
      fc.property(moves, (list) => {
        // GIVEN
        const passed: Record<Name, Frame[]> = { T1: [], T2: [], T3: [] };
        play(list, ({ operation, frames, now }) => {
          if (operation.kind !== "commit") return;
          const { by } = operation;
          passed[by].push(...frames);
          if (isEnding(now.transactions[by])) return;

          // WHEN
          const shown = passed[by].flatMap(({ path }) => path.map(({ step }) => step));

          // THEN
          const isWritten = now.transactions[by].ending?.steps.includes("write-undo-state");
          expect(shown).toHaveLength(isWritten ? Object.keys(flows.commit.steps).length : 0);
          expect(missingEdgesIn(flows, passed[by])).toEqual([]);
          passed[by] = [];
        });
      }),
      { numRuns: 1000 },
    );
  });

  it("shows only what the model has, and the result at the last step alone", () => {
    return everyOperation(({ frames }) => {
      // WHEN
      const unknown = frames.flatMap(({ rules: shown }) =>
        shown.filter((ref) => !isInRules(rules, ref) || ruleTitle(ref.rule) === ""),
      );

      // THEN
      expect(unknown).toEqual([]);
      expect(frames.map(({ result }) => result !== undefined)).toEqual(frames.map((_, at) => at === frames.length - 1));
    });
  });

  it("can always bring every transaction to its end", async () => {
    await fc.assert(
      fc.property(moves, (list) => {
        // GIVEN
        let server = play(list, () => {});

        // WHEN
        for (;;) {
          const ends = NAMES.flatMap((by) => [goOn(by), ...rollBack(by), ...commit(by), undo(by)]);
          const next = ends.find((operation) => canRun(server, operation));
          if (next === undefined) break;
          server = after(server, [next]);
        }

        // THEN
        expect(NAMES.map((name) => server.transactions[name].state)).toEqual(NAMES.map(() => "not-started"));
        expect([server.ids, server.table, server.numbers, server.waiting]).toEqual([[], [], [], []]);
      }),
      { numRuns: 1000 },
    );
  });

  it("runs every example to what its title says", () => {
    // WHEN
    const results = examples.map(({ title, server, operations }) => {
      const { server: now, result } = runAll(server, operations).at(-1)!;
      return [title, result, now.ids, now.numbers.map(({ number }) => number)];
    });

    // THEN
    expect(results).toEqual([
      ["読むだけのトランザクションは ID を得ない", "T1 の次のステートメントの開始時点は、番号 0", [], []],
      ["途中で読み書きに切り替わる", "T1 が行 1 を更新した。ステートメントは、まだ終わっていない", [254], []],
      ["一覧から外す順の途中で Read View を作る", "行 1 の値は 11 (ID 254 が書いた版)", [], [255]],
      [
        "同期の前に、待っていたトランザクションが進む",
        "T2 が行 1 を更新した。ステートメントは、まだ終わっていない",
        [255],
        [],
      ],
      ["ステートメントだけを戻す", "T1 は進行中のまま、行ロックも持ち続ける", [254], []],
      ["挿入だけのトランザクションは番号を取らない", "T1 のコミットが終わった", [], []],
    ]);
  });

  it("shows at each step of the examples the rules that the step follows", () => {
    // WHEN
    const shown = examples.map(({ title, server, operations }) => [title, rulesOf(runAll(server, operations))]);

    // THEN
    expect(Object.fromEntries(shown)).toEqual({
      "読むだけのトランザクションは ID を得ない": [
        "start-on-first-use start-read-only read-only-not-in-list",
        "copy-ids smallest-number",
        "",
        "commit-instruction record-savepoint statement-savepoint-only",
      ],
      途中で読み書きに切り替わる: [
        "switch-by-operation/rows.2 switch-before-row-lock switch-steps id-timing one-counter ids-sorted rewrite-view-creator",
        "",
        "",
      ],
      "一覧から外す順の途中で Read View を作る": [
        "begin-does-not-start",
        "start-on-first-use start-read-only read-only-not-in-list",
        "copy-ids smallest-number",
        "",
      ],
      "同期の前に、待っていたトランザクションが進む": [
        "number-timing number-before-state one-counter",
        "write-counter",
        "number-before-state",
        "commit-point",
        "committed-state leave-order stay-in-numbers",
        "leave-order stay-in-numbers",
        "release-after-committed sync-after-release",
        "",
      ],
      ステートメントだけを戻す: [
        "rollback-instruction statement-rollback-keeps-locks same-rollback rollback-order savepoint-lower-bound",
      ],
      挿入だけのトランザクションは番号を取らない: [
        "",
        "commit-point",
        "committed-state",
        "",
        "",
        "",
        "reuse",
        "sync-after-release durable-commit",
      ],
    });
  });

  it("shows the rules of the states that come up seldom", () => {
    // GIVEN
    const starts = "start-on-first-use start-read-only read-only-not-in-list";
    const entered = "switch-steps id-timing one-counter ids-sorted";
    const undone = "rollback-instruction statement-rollback-keeps-locks";
    const order = "commit-without-write-order";
    const updated = [begin("T1"), change("T1", "update", 2)];
    const cases: Record<string, [Operation[], Operation[], string[]]> = {
      "a read without a lock outside a BEGIN": [
        [],
        [read("T1", 1), end("T1"), ...commit("T1", 2)],
        [
          "start-on-first-use start-read-only autocommit-non-locking-read read-only-not-in-list",
          "copy-ids smallest-number",
          "",
          "commit-instruction commit-at-statement-end",
          `commit-without-write ${order}/rows.3`,
          `${order}/rows.3 reuse`,
        ],
      ],
      "a second read by the same Read View": [[begin("T1"), read("T1", 1), end("T1")], [read("T1", 2)], [""]],
      "a shared lock without an ID": [
        [begin("T1")],
        [read("T1", 1, "S"), end("T1"), ...commit("T1", 3)],
        [
          starts,
          "switch-by-operation/rows.4",
          "",
          "commit-instruction record-savepoint statement-savepoint-only",
          `commit-without-write ${order}/rows.1 committed-state release-after-committed`,
          `${order}/rows.1`,
          `${order}/rows.1 reuse`,
        ],
      ],
      "a commit of a transaction that only had a Read View": [
        [begin("T1"), read("T1", 1), end("T1")],
        commit("T1", 3),
        [`commit-without-write ${order}/rows.1 committed-state`, `${order}/rows.1`, `${order}/rows.1 reuse`],
      ],
      "an exclusive lock without a change": [
        [begin("T1")],
        [read("T1", 1, "X"), end("T1"), ...commit("T1", 5)],
        [
          starts,
          `switch-by-operation/rows.1 switch-before-row-lock ${entered}`,
          "",
          "",
          "commit-instruction record-savepoint statement-savepoint-only",
          `commit-without-write ${order}/rows.2`,
          `${order}/rows.2 committed-state`,
          `${order}/rows.2`,
          `${order}/rows.2 release-after-committed`,
          `${order}/rows.2 reuse`,
        ],
      ],
      "a transaction that begins with an insertion": [
        [begin("T1")],
        [change("T1", "insert", 5)],
        ["start-on-first-use start-read-write id-timing one-counter ids-sorted", ""],
      ],
      "an insertion after a read": [
        [begin("T1"), read("T1", 1), end("T1")],
        [change("T1", "insert", 5)],
        [`switch-by-operation/rows.3 ${entered} rewrite-view-creator`, ""],
      ],
      "a shared lock after an exclusive one": [[...updated, end("T1")], [read("T1", 1, "S")], ["", ""]],
      "a wait of a transaction without an ID": [
        [begin("T1"), change("T1", "update", 1), begin("T2")],
        [read("T2", 1, "S")],
        [starts, "switch-by-operation/rows.4"],
      ],
      "the undoing of an insertion": [
        [begin("T1"), change("T1", "insert", 5)],
        [undo("T1")],
        ["convert-implicit", `${undone} same-rollback rollback-order savepoint-lower-bound`],
      ],
      "the undoing of a read": [[begin("T1"), read("T1", 1)], [undo("T1")], [undone]],
      "the undoing of a statement outside a BEGIN": [
        [change("T1", "update", 1)],
        [undo("T1"), ...rollBack("T1")],
        ["rollback-instruction statement-rollback-outside-begin", "same-rollback rollback-order whole-rollback-bound"],
      ],
      "the rollback of a whole transaction": [
        updated,
        rollBack("T1", 9),
        [
          "same-rollback rollback-order whole-rollback-bound",
          "number-timing number-before-state one-counter",
          "whole-rollback-end number-before-state",
          "commit-point",
          "committed-state leave-order stay-in-numbers",
          "leave-order stay-in-numbers",
          "release-after-committed",
          "",
          "whole-rollback-sync",
          "reuse whole-rollback-sync",
        ],
      ],
      "the rollback of a transaction without a change": [
        [begin("T1"), read("T1", 1)],
        rollBack("T1", 4),
        [
          "",
          `whole-rollback-end commit-without-write ${order}/rows.1 committed-state`,
          `${order}/rows.1`,
          `${order}/rows.1 reuse`,
        ],
      ],
    };

    for (const [title, [before, list, steps]] of Object.entries(cases)) {
      // WHEN
      const frames = framesOf(before, list);

      // THEN
      expect([title, rulesOf(frames)]).toEqual([title, steps]);
    }
  });

  it("converts the implicit lock before it undoes the insertion, and leaves a gap lock", () => {
    // WHEN
    const frames = framesOf([begin("T1"), change("T1", "insert", 5)], [undo("T1")]);

    // THEN
    expect(frames.map(({ server }) => server.transactions.T1.locks)).toEqual([
      [{ row: 5, kind: "X" }],
      [{ row: 5, kind: "gap" }],
    ]);
  });

  it("writes the counter to the page right after a multiple of 256 is given out, also for an ID", () => {
    // GIVEN
    const before = [begin("T1"), change("T1", "insert", 5), begin("T2"), change("T2", "insert", 6), begin("T3")];

    // WHEN
    const frames = framesOf(before, [change("T3", "insert", 7)]);

    // THEN
    expect(frames.map(({ server }) => [server.transactions.T3.id, server.page])).toEqual([
      [256, undefined],
      [256, 257],
      [256, 257],
    ]);
    expect(rulesOf(frames)[1]).toBe("write-counter");
  });

  it("shows the result of an operation while the end is under way, and at its end", () => {
    // GIVEN
    const frames = framesOf([begin("T1"), change("T1", "update", 2)], rollBack("T1", 9));

    // WHEN
    const results = frames.flatMap(({ result = [] }) => result);

    // THEN
    expect(results.slice(0, 1)).toEqual(["T1 のロールバックは、9 段のうち 1 段まで進んだ"]);
    expect(results.at(-1)).toBe("T1 のロールバックが終わった");
  });

  it("does nothing for an operation that cannot run", () => {
    // GIVEN
    const changes = Array.from({ length: MAX_RECORDS }, () => [change("T1", "update", 2), end("T1")]).flat();
    const shared = [begin("T1"), read("T1", 1, "S"), end("T1"), begin("T2"), read("T2", 1, "S"), end("T2")];
    const cases: [Operation[], Operation[]][] = [
      [[], [end("T1"), undo("T1"), goOn("T1"), ...commit("T1"), ...rollBack("T1"), change("T1", "insert", 4)]],
      [[begin("T1")], [begin("T1"), ...commit("T1"), ...rollBack("T1"), read("T1", 3), change("T1", "insert", 6)]],
      [
        [begin("T1"), change("T1", "update", 1), begin("T2"), change("T2", "update", 1)],
        [begin("T1"), ...commit("T1"), read("T1", 1), goOn("T2"), end("T2"), undo("T2"), ...rollBack("T2")],
      ],
      [
        [begin("T1"), change("T1", "update", 1), end("T1"), ...commit("T1")],
        [...rollBack("T1"), begin("T1"), read("T1", 1), end("T1")],
      ],
      [
        [begin("T1"), ...changes],
        [change("T1", "update", 2), change("T1", "insert", 5)],
      ],
      [[...shared, change("T1", "update", 1)], [change("T2", "update", 1)]],
      [[begin("T1"), read("T1", 1), end("T1")], [begin("T1")]],
    ];

    for (const [before, refused] of cases) {
      // WHEN
      const server = before.length === 0 ? startServer() : serverAfter(before);
      const ran = refused.filter((operation) => run(server, operation).length > 0);

      // THEN
      expect(ran).toEqual([]);
    }
  });
});
