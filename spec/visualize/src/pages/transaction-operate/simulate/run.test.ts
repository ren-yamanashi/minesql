import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { headingOf } from "../../operate/frame-text";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, rules } from "../model-text";
import { ruleTitle } from "../rule-title";
import { FIRST_VALUE, MAX_RECORDS, type Name, NAMES, ROWS } from "../scale";
import { isEnding, isReadOnly, type Mode, type Server, startServer } from "../server";
import { everyOperation, moves, play } from "../testing/play";
import { after, canRun, type Operation, run, runAll } from "./run";
import type { Frame } from "./trace";

const begin = (by: Name): Operation => ({ by, kind: "begin" });
const snapshot = (by: Name): Operation => ({ by, kind: "begin-with-snapshot" });
const both = (by: Name): Operation[] => [begin(by), snapshot(by)];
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
const timeOut = (by: Name): Operation => ({ by, kind: "timeout" });
const disconnect = (by: Name): Operation => ({ by, kind: "disconnect" });
const commit = (by: Name, count = 1): Operation[] => Array.from({ length: count }, () => ({ by, kind: "commit" }));
const rollBack = (by: Name, count = 1): Operation[] => Array.from({ length: count }, () => ({ by, kind: "rollback" }));
const restart: Operation = { kind: "restart" };
/** A whole transaction that updates a row and commits, which takes an ID and a number. */
const write = (by: Name, row: number): Operation[] => [begin(by), change(by, "update", row), end(by), ...commit(by, 8)];
/** The rules of the three steps of a startup. */
const STARTUP = ["system-page-position", "counter-at-startup", "write-back-at-startup"];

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

const SCENES: Record<string, string> = {
  "a switch to read-write by a search for FOR UPDATE": "switch-by-operation/rows.1",
  "a switch to read-write by a search for an update": "switch-by-operation/rows.2",
  "a switch to read-write by an insertion": "switch-by-operation/rows.3",
  "a read for FOR SHARE, which does not switch": "switch-by-operation/rows.4",
  "a switch to read-write after the Read View was made": "rewrite-view-creator",
  "an end of a transaction that only read": "commit-without-write-order/rows.1",
  "an end of a transaction that switched and wrote nothing": "commit-without-write-order/rows.2",
  "an end of a read by autocommit": "commit-without-write-order/rows.3",
  "an end of a transaction that wrote": "commit-point",
  "an implicit lock that the undoing of a statement makes explicit": "convert-implicit",
  "a statement that is undone in a transaction": "statement-rollback-keeps-locks",
  "a statement that is undone outside of BEGIN": "statement-rollback-outside-begin",
  "a rollback of a transaction that wrote": "whole-rollback-bound",
  "a BEGIN with a transaction in progress": "begin-commits-previous",
  "a start with a consistent snapshot": "consistent-snapshot",
  "a wait for a row lock that goes past its limit": "rollback-range/rows.2",
  "a lost connection": "rollback-on-disconnect",
  "a startup after a crash": "counter-at-startup",
};

describe("run", () => {
  it("reaches every scene in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const lists = await fc.sample(moves, { numRuns: 1000, seed: 1 });

    // WHEN
    const passed = new Set<string>();
    for (const list of lists) {
      play(list, ({ frames }) => {
        for (const shown of rulesOf(frames)) for (const rule of shown.split(" ")) passed.add(rule);
      });
    }

    // THEN
    expect(Object.keys(SCENES).filter((scene) => !passed.has(SCENES[scene]))).toEqual([]);
  });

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
      expect(now.nextRow).toBe(Math.max(...ROWS) + 10 + expected.inserted * 10);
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
    return everyOperation(({ operation, before, now }) => {
      // WHEN
      const values = now.given.map(({ value }) => value);
      const taken = values.slice(before.given.length);

      // THEN an operation takes the values that follow the counter, and a startup takes none
      expect(taken).toEqual(taken.map((_, at) => before.counter + at));
      if (operation.kind !== "restart") expect(now.counter).toBe(before.counter + taken.length);
      expect(values.every((value, at) => at === 0 || value > values[at - 1])).toBe(true);
      expect(values.every((value) => value >= FIRST_VALUE)).toBe(true);
    });
  });

  it("starts the counter after a crash 2 × 256 past the value on the page, and writes it back before it gives one out", () => {
    // GIVEN the page was written when 256 was given out, and the counter has gone on to 258
    const before = [...write("T1", 20), ...write("T2", 30)];

    // WHEN
    const frames = framesOf(before, [restart]);
    const again = framesOf([...before, restart, ...write("T1", 20)], [restart]);

    // THEN
    expect(frames.map(({ server }) => [server.counter, server.page, server.numberLimit])).toEqual([
      [258, 257, 258],
      [769, 257, 769],
      [769, 769, 769],
    ]);
    expect(rulesOf(frames)).toEqual(STARTUP);
    expect(frames.map(({ text, note }) => [text, note])).toEqual([
      [
        "トランザクションシステムのページから、カウンタの値を読む",
        "クラッシュの前に次に払い出す値だった 258 は、メモリと一緒に消えた。ページに書いてある値は 257",
      ],
      [
        "読んだ値に 2 × 256 を足した値を、次に払い出す値にする",
        "257 + 2 × 256 = 769。クラッシュの前に最後に払い出した 257 より大きいので、値は重ならない",
      ],
      [
        "払い出しを始める前に、その値をページへ書き戻す",
        "ページの値を 769 にする。書き戻さないと、ページの値は 257 のまま残る。256 の倍数を払い出す前にもう 1 度クラッシュすると、次の起動も 257 を読み、同じ値を払い出す",
      ],
    ]);
    expect(frames.map(({ result }) => result)).toEqual([undefined, undefined, "次に払い出す値は 769"]);
    // THEN the second crash comes before a multiple of 256 is given out, and the startup reads what the first one wrote back
    expect(again.map(({ server }) => [server.counter, server.page])).toEqual([
      [771, 769],
      [1281, 769],
      [1281, 1281],
    ]);
    expect(again.at(-1)!.server.given.map(({ value }) => value)).toEqual([254, 255, 256, 257, 769, 770]);
    // THEN a server that has given no value out says nothing about the last one
    expect(run(startServer(), restart)[1].note).toBe("254 + 2 × 256 = 766");
  });

  it("loses at a crash what the memory held, and keeps the rows and the values that were given out", () => {
    return everyOperation(({ operation, before, now, frames }) => {
      // GIVEN
      if (operation.kind !== "restart") return;

      // THEN no transaction is in progress or in the middle of its end
      expect(NAMES.map((name) => [before.transactions[name].state, isEnding(before.transactions[name])])).toEqual(
        NAMES.map(() => ["not-started", false]),
      );
      // THEN the counter goes on past every value that was given out, and the page has it before the next one
      expect(rulesOf(frames)).toEqual(STARTUP);
      expect([now.counter, now.page, now.numberLimit]).toEqual(NAMES.map(() => before.page + 2 * 256));
      expect(now.given.every(({ value }) => value < now.counter)).toBe(true);
      expect(frames[1].server.page).toBe(before.page);
      // THEN only the sessions are gone
      expect(NAMES.map((name) => now.transactions[name])).toEqual(NAMES.map(() => startServer().transactions.T1));
      expect([now.rows, now.nextRow, now.given]).toEqual([before.rows, before.nextRow, before.given]);
      expect([now.ids, now.table, now.numbers, now.waiting]).toEqual([[], [], [], []]);
    });
  });

  it("keeps a read-only transaction out of the lists, and ends it without the redo log", () => {
    return everyOperation(({ operation, now, frames }) => {
      if (operation.kind === "restart") return;
      for (const name of NAMES) {
        // GIVEN
        const { id, state, ending } = now.transactions[name];
        if (state === "not-started" || id !== 0) continue;

        // WHEN the steps at which it is read-only, which are not those of the commit before its BEGIN
        const own = frames.filter(({ server }) => name === operation.by && isReadOnly(server.transactions[name]));

        // THEN
        expect(own.flatMap(({ path }) => path)).toEqual([]);
        expect(now.table.some((one) => one.name === name)).toBe(false);
        expect(now.numbers.some((one) => one.name === name)).toBe(false);
        expect(ending?.steps ?? []).not.toContain("commit-mini-transaction");
        expect(ending?.steps ?? []).not.toContain("sync-redo");
      }
    });
  });

  it("has every number that a Read View does not see at or above the limit of the Read View", () => {
    return everyOperation(({ now, expected }) => {
      for (const name of NAMES) {
        // GIVEN
        const { view } = now.transactions[name];
        if (view === undefined) continue;
        const own = expected.of(name);
        const hidden = expected.all.filter((one) => one !== own && !own?.committed?.has(one));

        // WHEN
        const numbers = hidden.flatMap(({ number }) => (number === undefined ? [] : [number]));

        // THEN
        expect(numbers.filter((number) => number < view.numberLimit)).toEqual([]);
      }
    });
  });

  it("reads without a lock the newest version that was committed when the Read View was made, or its own", () => {
    return everyOperation(({ operation, frames, expected }) => {
      // GIVEN
      if (operation.kind !== "statement") return;
      const { by, statement } = operation;
      if (statement.kind !== "read" || statement.mode !== undefined) return;
      const { value, by: writer } = expected.seenBy(expected.of(by)!, statement.row);

      // WHEN
      const { result } = frames.at(-1)!;

      // THEN
      expect(result).toBe(`行 ${statement.row} の値は ${value} (ID ${writer} が書いたバージョン)`);
    });
  });

  it("reads its own change, and not one that was not committed when the Read View was made", () => {
    // GIVEN
    const cases: Record<string, [Operation[], string]> = {
      "its own change after the Read View was made": [
        [begin("T1"), read("T1", 10), end("T1"), change("T1", "update", 10), end("T1")],
        "行 10 の値は 101 (ID 254 が書いたバージョン)",
      ],
      "a change of a transaction that got its ID after the Read View was made": [
        [begin("T1"), read("T1", 10), end("T1"), change("T2", "update", 10), end("T2"), ...commit("T2", 8)],
        "行 10 の値は 100 (ID 253 が書いたバージョン)",
      ],
      "a change of a transaction that was in the array when the Read View was made": [
        [begin("T2"), change("T2", "update", 10), begin("T1")],
        "行 10 の値は 100 (ID 253 が書いたバージョン)",
      ],
      "a change that was committed after a BEGIN, before the first read": [
        [begin("T1"), change("T2", "update", 10), end("T2"), ...commit("T2", 8)],
        "行 10 の値は 101 (ID 254 が書いたバージョン)",
      ],
      "a change that was committed after a start with a consistent snapshot": [
        [snapshot("T1"), change("T2", "update", 10), end("T2"), ...commit("T2", 8)],
        "行 10 の値は 100 (ID 253 が書いたバージョン)",
      ],
    };

    for (const [title, [before, expected]] of Object.entries(cases)) {
      // WHEN
      const { result } = framesOf(before, [read("T1", 10)]).at(-1)!;

      // THEN
      expect([title, result]).toEqual([title, expected]);
    }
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

  it("commits the transaction in progress before a BEGIN, and goes on with the BEGIN right after the last step", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind === "restart") return;
      const { by, kind } = operation;
      const was = before.transactions[by];
      const isBegin = kind === "begin" || kind === "begin-with-snapshot";
      const waited = kind === "commit" && !isEnding(now.transactions[by]) ? was.ending?.begin : undefined;

      // WHEN
      const { state, id, isInBegin, view, ending, ...one } = now.transactions[by];

      // THEN a BEGIN with a transaction in progress begins the commit, and changes nothing else
      if (isBegin && was.state === "active") {
        expect([ending?.kind, ending?.begin, ending?.done]).toEqual(["commit", kind, 0]);
        expect([state, id, isInBegin, view, one.undo, one.locks]).toEqual([
          "active",
          was.id,
          true,
          was.view,
          was.undo,
          was.locks,
        ]);
        return;
      }
      const entered = isBegin ? kind : waited;
      if (entered === undefined) return;

      // THEN only the one with a consistent snapshot starts the transaction, with a Read View and without an ID
      const isStarted = entered === "begin-with-snapshot";
      expect([isInBegin, ending, state, id]).toEqual([true, undefined, isStarted ? "active" : "not-started", 0]);
      expect(view).toEqual(
        isStarted ? { creator: 0, active: now.ids, hiddenFrom: now.counter, numberLimit: now.numberLimit } : undefined,
      );
      expect([one.undo, one.locks, one.statement]).toEqual([[], [], undefined]);
    });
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

  it("undoes at a timeout the statement that waited alone, and takes its waiting lock out of the queue", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "timeout") return;
      const { by } = operation;
      const { isInBegin, undo: records, locks, state } = before.transactions[by];
      expect(before.waiting.map(({ name }) => name)).toContain(by);

      // WHEN
      const undone = now.transactions[by];

      // THEN
      expect(now.waiting.map(({ name }) => name)).not.toContain(by);
      expect([undone.wait, undone.statement, undone.undo, undone.locks]).toEqual([
        undefined,
        undefined,
        records,
        locks,
      ]);
      expect([undone.state, undone.ending?.kind, undone.ending?.done]).toEqual(
        isInBegin ? [state, undefined, undefined] : [state, "rollback", 0],
      );
    });
  });

  it("begins the rollback of the whole transaction when the connection is lost, also in the middle of a statement", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "disconnect") return;
      expect(before.transactions[operation.by].state).toBe("active");

      // WHEN
      const { ending, statement, state } = now.transactions[operation.by];

      // THEN
      expect([ending?.kind, ending?.steps[0], ending?.done, statement, state]).toEqual([
        "rollback",
        "undo",
        0,
        undefined,
        "active",
      ]);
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
        play(list, ({ operation, frames, before, now }) => {
          if (operation.kind !== "commit") return;
          const { by } = operation;
          passed[by].push(...frames);
          if (isEnding(now.transactions[by])) return;

          // WHEN
          const shown = passed[by].flatMap(({ path }) => path.map(({ step }) => step));

          // THEN the end is that of before the last step, since a BEGIN that it came before puts it away
          const isWritten = before.transactions[by].ending?.steps.includes("write-undo-state");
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
      [
        "読むだけのトランザクションは ID を得ない",
        "T1 の次のステートメントの開始時点は、undo ログレコードの番号 0",
        [],
        [],
      ],
      ["途中で読み書きに切り替わる", "T1 が行 10 を更新した。ステートメントは、まだ終わっていない", [254], []],
      ["一覧から外す順の途中で Read View を作る", "行 10 の値は 101 (ID 254 が書いたバージョン)", [], [255]],
      [
        "同期の前に、待っていたトランザクションが進む",
        "T2 が行 10 を更新した。ステートメントは、まだ終わっていない",
        [255],
        [],
      ],
      ["ステートメントだけを戻す", "T1 は進行中のまま、行ロックも持ち続ける", [254], []],
      ["挿入だけのトランザクションは番号を取らない", "T1 のコミットが終わった", [], []],
      [
        "進行中のトランザクションがあるときに BEGIN をする",
        "T1 の次のステートメントが、トランザクションを始める",
        [],
        [],
      ],
      ["読む前に作った Read View で読む", "行 10 の値は 100 (ID 253 が書いたバージョン)", [], []],
      [
        "ロック待ちのタイムアウトでは、ステートメントだけを戻す",
        "T2 は進行中のまま、行ロックも持ち続ける",
        [254, 255],
        [],
      ],
      ["接続が切れると、トランザクション全体を戻す", "T1 のロールバックが終わった", [], []],
      ["クラッシュして起動すると、カウンタはページの値の先から始まる", "次に払い出す値は 769", [], []],
      ["続けてクラッシュしても、払い出す値は重ならない", "次に払い出す値は 1281", [], []],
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
      "進行中のトランザクションがあるときに BEGIN をする": [
        "begin-commits-previous",
        "number-timing number-before-state one-counter",
        "number-before-state",
        "commit-point",
        "committed-state leave-order stay-in-numbers",
        "leave-order stay-in-numbers",
        "release-after-committed",
        "",
        "reuse",
        "sync-after-release durable-commit",
        "begin-does-not-start",
      ],
      "読む前に作った Read View で読む": [
        "consistent-snapshot read-only-not-in-list",
        "consistent-snapshot copy-ids smallest-number",
        "number-timing number-before-state one-counter",
        "number-before-state",
        "commit-point",
        "committed-state leave-order stay-in-numbers",
        "leave-order stay-in-numbers",
        "release-after-committed",
        "",
        "reuse",
        "sync-after-release durable-commit",
        "",
      ],
      "ロック待ちのタイムアウトでは、ステートメントだけを戻す": [
        "",
        "rollback-range/rows.2 timeout-rollback-config",
        "rollback-instruction statement-rollback-keeps-locks",
      ],
      "接続が切れると、トランザクション全体を戻す": [
        "rollback-on-disconnect",
        "same-rollback rollback-order whole-rollback-bound",
        "whole-rollback-end number-timing number-before-state one-counter",
        "whole-rollback-end number-before-state",
        "commit-point",
        "committed-state leave-order stay-in-numbers",
        "leave-order stay-in-numbers",
        "release-after-committed",
        "",
        "whole-rollback-sync",
        "reuse whole-rollback-sync",
      ],
      "クラッシュして起動すると、カウンタはページの値の先から始まる": STARTUP,
      "続けてクラッシュしても、払い出す値は重ならない": STARTUP,
    });
  });

  it("shows the rules of the states that come up seldom", () => {
    // GIVEN
    const starts = "start-on-first-use start-read-only read-only-not-in-list";
    const entered = "switch-steps id-timing one-counter ids-sorted";
    const undone = "rollback-instruction statement-rollback-keeps-locks";
    const order = "commit-without-write-order";
    const updated = [begin("T1"), change("T1", "update", 20)];
    const cases: Record<string, [Operation[], Operation[], string[]]> = {
      "a read without a lock outside a BEGIN": [
        [],
        [read("T1", 10), end("T1"), ...commit("T1", 2)],
        [
          "start-on-first-use start-read-only autocommit-non-locking-read read-only-not-in-list",
          "copy-ids smallest-number",
          "",
          "commit-instruction commit-at-statement-end",
          `commit-without-write ${order}/rows.3`,
          `${order}/rows.3 reuse`,
        ],
      ],
      "a second read by the same Read View": [[begin("T1"), read("T1", 10), end("T1")], [read("T1", 20)], [""]],
      "a shared lock without an ID": [
        [begin("T1")],
        [read("T1", 10, "S"), end("T1"), ...commit("T1", 3)],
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
        [begin("T1"), read("T1", 10), end("T1")],
        commit("T1", 3),
        [`commit-without-write ${order}/rows.1 committed-state`, `${order}/rows.1`, `${order}/rows.1 reuse`],
      ],
      "a BEGIN with a transaction in progress that only had a Read View": [
        [begin("T1"), read("T1", 10), end("T1")],
        [begin("T1"), ...commit("T1", 3)],
        [
          "begin-commits-previous",
          `commit-without-write ${order}/rows.1 committed-state`,
          `${order}/rows.1`,
          `${order}/rows.1 reuse`,
          "begin-does-not-start",
        ],
      ],
      "a start with a consistent snapshot with a transaction in progress that such a start began": [
        [snapshot("T1")],
        [snapshot("T1"), ...commit("T1", 3)],
        [
          "begin-commits-previous",
          `commit-without-write ${order}/rows.1 committed-state`,
          `${order}/rows.1`,
          `${order}/rows.1 reuse`,
          "consistent-snapshot read-only-not-in-list",
          "consistent-snapshot copy-ids smallest-number",
        ],
      ],
      "an exclusive lock without a change": [
        [begin("T1")],
        [read("T1", 10, "X"), end("T1"), ...commit("T1", 5)],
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
        [change("T1", "insert", 50)],
        ["start-on-first-use start-read-write id-timing one-counter ids-sorted", ""],
      ],
      "an insertion after a read": [
        [begin("T1"), read("T1", 10), end("T1")],
        [change("T1", "insert", 50)],
        [`switch-by-operation/rows.3 ${entered} rewrite-view-creator`, ""],
      ],
      "a shared lock after an exclusive one": [[...updated, end("T1")], [read("T1", 10, "S")], ["", ""]],
      "a wait of a transaction without an ID": [
        [begin("T1"), change("T1", "update", 10), begin("T2")],
        [read("T2", 10, "S")],
        [starts, "switch-by-operation/rows.4"],
      ],
      "the undoing of an insertion": [
        [begin("T1"), change("T1", "insert", 50)],
        [undo("T1")],
        ["convert-implicit", `${undone} same-rollback rollback-order savepoint-lower-bound`],
      ],
      "the undoing of a read": [[begin("T1"), read("T1", 10)], [undo("T1")], [undone]],
      "the undoing of a statement outside a BEGIN": [
        [change("T1", "update", 10)],
        [undo("T1"), ...rollBack("T1")],
        ["rollback-instruction statement-rollback-outside-begin", "same-rollback rollback-order whole-rollback-bound"],
      ],
      "the rollback of a whole transaction": [
        updated,
        rollBack("T1", 9),
        [
          "same-rollback rollback-order whole-rollback-bound",
          "whole-rollback-end number-timing number-before-state one-counter",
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
        [begin("T1"), read("T1", 10)],
        rollBack("T1", 4),
        [
          "",
          `whole-rollback-end commit-without-write ${order}/rows.1 committed-state`,
          `${order}/rows.1`,
          `${order}/rows.1 reuse`,
        ],
      ],
      "a timeout outside a BEGIN": [
        [begin("T1"), change("T1", "update", 10), change("T2", "update", 10)],
        [timeOut("T2")],
        ["rollback-range/rows.2 timeout-rollback-config", "rollback-instruction statement-rollback-outside-begin"],
      ],
      "a lost connection of a transaction without a change": [
        [begin("T1"), read("T1", 10)],
        [disconnect("T1"), ...rollBack("T1", 4)],
        [
          "rollback-on-disconnect",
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

  it("says in the heading and the note of a step what holds in its case", () => {
    // GIVEN
    const updated = (by: Name, row: number): Operation[] => [begin(by), change(by, "update", row), end(by)];
    const inserted = [begin("T1"), change("T1", "insert", 50), end("T1")];
    const locked = (mode: Mode): Operation[] => [begin("T1"), read("T1", 10, mode), end("T1")];
    // The step is the last one of the operations. `undefined` stands for a step without a note
    const cases: Record<string, [Operation[], [string, string | undefined]]> = {
      "a start by an update": [
        [begin("T1"), change("T1", "update", 10)],
        ["行 10 を更新する", "番号 0 の undo ログレコードを書き、値を 100 から 101 に変える"],
      ],
      "an insertion": [
        [begin("T1"), change("T1", "insert", 50)],
        ["行 50 を挿入する", "番号 0 の undo ログレコードを書く。挿入したレコードは、暗黙のロックが守る"],
      ],
      "a read of the newest version": [
        [begin("T1"), read("T1", 10)],
        ["行 10 の、Read View から見えるバージョンを読む", "最も新しいバージョンが見える"],
      ],
      "a read of an older version": [
        [...updated("T2", 10), begin("T1"), read("T1", 10)],
        ["行 10 の、Read View から見えるバージョンを読む", "ID 254 の変更は見えないので、前のバージョンを読む"],
      ],
      "a second read of an older version": [
        [begin("T1"), read("T1", 10), end("T1"), ...updated("T2", 10), read("T1", 10)],
        [
          "行 10 の、Read View から見えるバージョンを読む",
          "前に作った Read View を使う。ID 254 の変更は見えないので、前のバージョンを読む",
        ],
      ],
      "an undo log of updates": [
        [...updated("T1", 10), ...commit("T1")],
        [
          "mini-transaction で undo ログの状態を書き換え、更新 undo ログを History List に入れる",
          "更新 undo ログは、トランザクション番号 255 で History List に入る",
        ],
      ],
      "an undo log of insertions alone": [
        [...inserted, ...commit("T1")],
        [
          "mini-transaction で、挿入 undo ログの状態を書き換える",
          "更新 undo ログを持たないので、トランザクション番号は取らない",
        ],
      ],
      "the mini-transaction of a commit": [
        [...updated("T1", 10), ...commit("T1", 2)],
        ["mini-transaction をコミットする", "ファイル上の構造でのコミットが成り立つ。redo ログは、まだ同期していない"],
      ],
      "the mini-transaction of a rollback": [
        [...updated("T1", 10), ...rollBack("T1", 3)],
        [
          "mini-transaction をコミットする",
          "変更を戻した状態で、ファイル上の構造でのコミットが成り立つ。redo ログは、まだ同期していない",
        ],
      ],
      "leaving the array with a number and without a Read View": [
        [...updated("T1", 10), ...commit("T1", 3)],
        [
          "ID の配列から外し、状態をコミット済みにする",
          "ここから後に作る Read View は、ID 254 をコピーしないので、このトランザクションの変更が見える。トランザクション番号 255 は、番号の一覧にまだ残る",
        ],
      ],
      "leaving the array with a Read View and without a number": [
        [begin("T1"), read("T1", 10), end("T1"), change("T1", "insert", 50), end("T1"), ...commit("T1", 3)],
        [
          "ID の配列から外し、Read View を閉じ、状態をコミット済みにする",
          "ここから後に作る Read View は、ID 254 をコピーしないので、このトランザクションの変更が見える",
        ],
      ],
      "leaving the array in a rollback": [
        [...inserted, ...rollBack("T1", 4)],
        ["ID の配列から外し、状態をコミット済みにする", "ここから後に作る Read View は、ID 254 をコピーしない"],
      ],
      "leaving the list of the numbers as the last one": [
        [...updated("T1", 10), ...commit("T1", 4)],
        [
          "ID から引く表と番号の一覧から外す",
          "次に作る Read View のトランザクション番号の下限は、一覧が空になったので、次に払い出す値の 256 になる",
        ],
      ],
      "leaving the list of the numbers before another one": [
        [...updated("T1", 20), ...updated("T2", 30), ...commit("T1"), ...commit("T2"), ...commit("T1", 3)],
        [
          "ID から引く表と番号の一覧から外す",
          "次に作る Read View のトランザクション番号の下限は、最小の番号 257 になる",
        ],
      ],
      "leaving the table without a number": [
        [...inserted, ...commit("T1", 4)],
        ["ID から引く表から外す", "番号の一覧には入っていない。暗黙のロックも、この表で判定するので、ここで無くなる"],
      ],
      "a release that no transaction waits for": [
        [...updated("T1", 10), ...commit("T1", 5)],
        ["行ロックをすべて解放する", "行ロックを待っているトランザクションは無い"],
      ],
      "a release that ends a wait": [
        [...updated("T1", 10), begin("T2"), change("T2", "update", 10), ...commit("T1", 5)],
        ["行ロックをすべて解放する", "T2 の待ちが終わり、続きを進められる"],
      ],
      "a release without a row lock": [
        [...inserted, ...commit("T1", 5)],
        ["解放する行ロックは無い", undefined],
      ],
      "a release of a read-only transaction": [
        [...locked("S"), ...commit("T1")],
        ["行ロックをすべて解放する", "先に、状態をコミット済みにする。行ロックを待っているトランザクションは無い"],
      ],
      "closing the Read View of a read-only transaction": [
        [begin("T1"), read("T1", 10), end("T1"), ...commit("T1", 2)],
        ["Read View を閉じる", undefined],
      ],
      "no Read View to close, before the state": [
        [...locked("X"), ...commit("T1", 2)],
        ["閉じる Read View は無い", "続けて、状態をコミット済みにする"],
      ],
      "an undo log of insertions to dispose of": [
        [...inserted, ...commit("T1", 6)],
        [
          "挿入 undo ログを解放するか、次のトランザクションのために取っておく",
          "挿入した行の前のバージョンを読む Read View は無いので、パージを待たない",
        ],
      ],
      "no undo log of insertions": [
        [...updated("T1", 10), ...commit("T1", 6)],
        ["片付ける挿入 undo ログは無い", undefined],
      ],
      "the redo log of a commit": [
        [...updated("T1", 10), ...commit("T1", 8)],
        ["コミットの LSN まで redo ログを同期する", "redo ログがディスクに届き、コミットが永続になる"],
      ],
      "the redo log of a rollback": [
        [...updated("T1", 10), ...rollBack("T1", 8)],
        ["redo ログを同期する", "コミットと違い、状態を未開始に戻す前に同期する"],
      ],
      "the state of a transaction with an ID": [
        [...updated("T1", 10), ...commit("T1", 7)],
        ["状態を未開始に戻す", "ID を 254 から 0 に戻し、次のトランザクションに使い直す"],
      ],
      "the state of a transaction without an ID": [
        [...locked("S"), ...commit("T1", 3)],
        ["状態を未開始に戻す", "次のトランザクションに使い直す"],
      ],
      "the undoing of a statement": [
        [...updated("T1", 10), change("T1", "update", 20), undo("T1")],
        [
          "番号 1 の undo ログレコードで、変更を戻す",
          "セーブポイントの番号は 1。次の undo ログレコードの番号も 1 に戻る",
        ],
      ],
      "the undoing of a whole transaction": [
        [...updated("T1", 10), change("T1", "update", 20), end("T1"), ...rollBack("T1")],
        [
          "番号 1、0 の undo ログレコードで、変更を新しい順に戻す",
          "undo ログレコードの番号の下限は 0。次の undo ログレコードの番号も 0 に戻る",
        ],
      ],
      "nothing to undo": [
        [begin("T1"), read("T1", 10), undo("T1")],
        ["戻す undo ログレコードは無い", "このステートメントの変更で、戻していないものは無い"],
      ],
      "nothing to undo in a whole transaction": [
        [begin("T1"), read("T1", 10), ...rollBack("T1")],
        ["戻す undo ログレコードは無い", "このトランザクションの変更で、戻していないものは無い"],
      ],
      "a lost connection": [
        [begin("T1"), change("T1", "update", 10), disconnect("T1")],
        [
          "接続が切れ、トランザクション全体のロールバックを始める",
          "進行中のトランザクションがあるので、ステートメントの途中でも全体を戻す",
        ],
      ],
      "a BEGIN with a transaction in progress": [
        [...updated("T1", 10), begin("T1")],
        [
          "BEGIN を受け取り、進行中のトランザクションのコミットを始める",
          "進行中のトランザクションがあるので、BEGIN の前にコミットする",
        ],
      ],
      "a start with a consistent snapshot with a transaction in progress": [
        [...updated("T1", 10), snapshot("T1")],
        [
          "START TRANSACTION WITH CONSISTENT SNAPSHOT を受け取り、進行中のトランザクションのコミットを始める",
          "進行中のトランザクションがあるので、START TRANSACTION WITH CONSISTENT SNAPSHOT の前にコミットする",
        ],
      ],
      "the BEGIN after the last step of the commit before it": [
        [...updated("T1", 10), begin("T1"), ...commit("T1", 8)],
        ["BEGIN を受け取る", "ストレージエンジンのトランザクションは、まだ始まらない。状態は未開始のまま"],
      ],
    };

    for (const [title, [list, expected]] of Object.entries(cases)) {
      // WHEN
      const frame = framesOf([], list).at(-1)!;

      // THEN
      expect([title, headingOf(flows, frame), frame.note]).toEqual([title, ...expected]);
    }
  });

  it("points at a timeout at the row of the lock wait timeout in the range that an error undoes", () => {
    // GIVEN
    const { rows } = rules["rollback-range"] as unknown as { rows: { key: string[]; value: string[] }[] };
    const waiting = [begin("T1"), change("T1", "update", 10), begin("T2"), change("T2", "update", 10)];

    // WHEN
    const [{ rules: shown }] = framesOf(waiting, [timeOut("T2")]);
    const part = shown.find(({ rule }) => rule === "rollback-range")?.part;

    // THEN
    expect(rows[Number(part?.replace("rows.", "")) - 1]).toMatchObject({
      key: ["ロック待ちのタイムアウト"],
      value: ["既定ではステートメントだけ"],
    });
  });

  it("says after the rollback of a statement that the row locks stay only when the transaction has one", () => {
    // GIVEN
    const cases: Record<string, [Operation[], string]> = {
      "no lock": [[begin("T1"), read("T1", 10)], "T1 は進行中のまま"],
      "an implicit lock alone": [
        [begin("T1"), change("T1", "insert", 50), end("T1"), read("T1", 10)],
        "T1 は進行中のまま",
      ],
      "a record lock": [[begin("T1"), read("T1", 10, "S")], "T1 は進行中のまま、行ロックも持ち続ける"],
    };

    for (const [title, [before, result]] of Object.entries(cases)) {
      // WHEN
      const frames = framesOf(before, [undo("T1")]);

      // THEN
      expect([title, frames.at(-1)?.result]).toEqual([title, result]);
    }
  });

  it("says at a timeout whose wait ends with it, and undoes the statement by where the transaction is", () => {
    // GIVEN
    const left = "待つ時間が上限を越えたので、待っている行ロックを待機キューから外す。";
    const alone = "既定では、待っていたステートメントだけを戻す";
    const held = [begin("T1"), change("T1", "update", 10)];
    const shared = [begin("T1"), read("T1", 10, "S"), end("T1")];
    const cases: Record<string, [Operation[], [string, string | undefined][], string]> = {
      "in a BEGIN": [
        [...held, begin("T2"), change("T2", "update", 10)],
        [
          ["行 10 のレコードロックの待ちを打ち切る", `${left}${alone}`],
          ["戻す undo ログレコードは無い", "このステートメントの変更で、戻していないものは無い"],
        ],
        "T2 は進行中のまま",
      ],
      "in a BEGIN with a row lock of an earlier statement": [
        [...held, begin("T2"), change("T2", "update", 30), end("T2"), change("T2", "update", 10)],
        [
          ["行 10 のレコードロックの待ちを打ち切る", `${left}${alone}`],
          ["戻す undo ログレコードは無い", "このステートメントの変更で、戻していないものは無い"],
        ],
        "T2 は進行中のまま、行ロックも持ち続ける",
      ],
      "outside a BEGIN": [
        [...held, change("T2", "update", 10)],
        [
          ["行 10 のレコードロックの待ちを打ち切る", `${left}${alone}`],
          [
            "ステートメントのロールバックの指示を受け、トランザクション全体のロールバックを始める",
            "BEGIN の外なので、ステートメントのロールバックがトランザクション全体のロールバックになる",
          ],
        ],
        "T2 のロールバックを、1 ステップずつ進められる",
      ],
      "with a lock that waited behind it alone": [
        [...shared, begin("T2"), change("T2", "update", 10), begin("T3"), read("T3", 10, "S")],
        [
          ["行 10 のレコードロックの待ちを打ち切る", `${left}T3 の待ちが終わり、続きを進められる。${alone}`],
          ["戻す undo ログレコードは無い", "このステートメントの変更で、戻していないものは無い"],
        ],
        "T2 は進行中のまま",
      ],
    };

    for (const [title, [before, steps, result]] of Object.entries(cases)) {
      // WHEN
      const frames = framesOf(before, [timeOut("T2")]);

      // THEN
      expect([title, frames.map((frame) => [headingOf(flows, frame), frame.note])]).toEqual([title, steps]);
      expect([title, frames.at(-1)?.result]).toEqual([title, result]);
    }
  });

  it("says in the notes of the first steps of a statement what holds in its case", () => {
    // GIVEN
    const started = "T1 のトランザクションを、読み取り専用として始める";
    const switched = "ID 254 を払い出し、ID の配列と ID から引く表に入れる";
    const updated = (by: Name, row: number): Operation[] => [begin(by), change(by, "update", row), end(by)];
    const cases: Record<string, [Operation[], Operation, [string, string][]]> = {
      "an update as the first operation": [
        [begin("T1")],
        change("T1", "update", 10),
        [
          [started, "更新は、対象の行を探す読み取りから始まるので、ID は 0 のまま。一覧に入らない"],
          ["T1 を、読み書きに切り替える", switched],
          ["行 10 の X のレコードロックを取る", "衝突するロックは無い。T1 のトランザクションの終わりまで持つ"],
        ],
      ],
      "a read as the first operation, with the limit of an empty list": [
        [begin("T1")],
        read("T1", 10),
        [
          [started, "最初の操作が読み取りなので、ID は 0 のまま。一覧に入らない"],
          [
            "Read View を作る",
            "ID の配列 [] をコピーする。トランザクション番号の下限は、番号の一覧が空になった時点の、次に払い出す値 254",
          ],
        ],
      ],
      "a start with a consistent snapshot": [
        updated("T2", 10),
        snapshot("T1"),
        [
          [
            "START TRANSACTION WITH CONSISTENT SNAPSHOT を受け取り、T1 のトランザクションを始める",
            "BEGIN と違い、最初のステートメントを待たずに始める。読み書きに切り替わっていないので、ID は 0 のまま。一覧に入らない",
          ],
          [
            "Read View を作る",
            "ID の配列 [254] をコピーする。トランザクション番号の下限は、番号の一覧が空になった時点の、次に払い出す値 254",
          ],
        ],
      ],
      "a read after a start with a consistent snapshot": [
        [snapshot("T1")],
        read("T1", 10),
        [
          [
            "行 10 の、Read View から見えるバージョンを読む",
            "前に作った Read View を使う。最も新しいバージョンが見える",
          ],
        ],
      ],
      "a read outside a BEGIN": [
        [],
        read("T1", 10),
        [[started, "ID は 0 のまま。BEGIN の外のロックなしの読み取りなので、読み取り専用に固定する"]],
      ],
      "a shared lock of a transaction without an ID": [
        [begin("T1")],
        read("T1", 10, "S"),
        [
          [started, "最初の操作が読み取りなので、ID は 0 のまま。一覧に入らない"],
          ["行 10 の S のレコードロックを取る", "共有の行ロックなので読み書きに切り替わらず、ID は 0 のまま"],
        ],
      ],
      "a switch after the Read View was made": [
        [begin("T1"), read("T1", 10), end("T1")],
        change("T1", "update", 10),
        [
          [
            "T1 を、読み書きに切り替える",
            `${switched}。前に作った Read View の作成者の ID も、0 から 254 に書き換える`,
          ],
        ],
      ],
      "a Read View of a transaction whose own ID is in the array": [
        updated("T1", 10),
        read("T1", 10),
        [
          [
            "Read View を作る",
            "ID の配列 [254] から、自分の ID 254 を除いてコピーする。トランザクション番号の下限は、番号の一覧が空になった時点の、次に払い出す値 254",
          ],
        ],
      ],
      "a Read View with the limit of the smallest number": [
        [...updated("T2", 10), ...commit("T2"), begin("T1"), read("T1", 20, "S"), end("T1")],
        read("T1", 10),
        [
          [
            "Read View を作る",
            "ID の配列 [254] をコピーする。トランザクション番号の下限は、番号の一覧の最小の番号 255",
          ],
        ],
      ],
    };

    for (const [title, [before, operation, expected]] of Object.entries(cases)) {
      // WHEN
      const shown = framesOf(before, [operation]).map((frame) => [headingOf(flows, frame), frame.note]);

      // THEN
      expect([title, shown.slice(0, expected.length)]).toEqual([title, expected]);
    }
  });

  it("points at the array of the IDs when a transaction leaves it", () => {
    // WHEN
    const [frame] = framesOf([begin("T1"), change("T1", "update", 10), end("T1"), ...commit("T1", 2)], commit("T1"));

    // THEN
    expect(frame.focus).toEqual({ names: ["T1"], parts: ["ids"], views: [], endings: ["T1"] });
  });

  it("converts the implicit lock before it undoes the insertion, and leaves a gap lock", () => {
    // WHEN
    const frames = framesOf([begin("T1"), change("T1", "insert", 50)], [undo("T1")]);

    // THEN
    expect(frames.map(({ server }) => server.transactions.T1.locks)).toEqual([
      [{ row: 50, kind: "X" }],
      [{ row: 50, kind: "gap" }],
    ]);
  });

  it("writes the counter to the page right after a multiple of 256 is given out, also for an ID", () => {
    // GIVEN
    const before = [begin("T1"), change("T1", "insert", 50), begin("T2"), change("T2", "insert", 60), begin("T3")];

    // WHEN
    const frames = framesOf(before, [change("T3", "insert", 70)]);

    // THEN
    expect(frames.map(({ server }) => [server.transactions.T3.id, server.page])).toEqual([
      [256, 254],
      [256, 257],
      [256, 257],
    ]);
    expect(rulesOf(frames)[1]).toBe("write-counter");
  });

  it("shows the result of an operation while the end is under way, and at its end", () => {
    // GIVEN
    const frames = framesOf([begin("T1"), change("T1", "update", 20)], rollBack("T1", 9));

    // WHEN
    const results = frames.flatMap(({ result = [] }) => result);

    // THEN
    expect(results.slice(0, 1)).toEqual(["T1 のロールバックは、9 ステップのうち 1 ステップまで進んだ"]);
    expect(results.at(-1)).toBe("T1 のロールバックが終わった");
  });

  it("does nothing for an operation that cannot run", () => {
    // GIVEN
    const changes = Array.from({ length: MAX_RECORDS }, () => [change("T1", "update", 20), end("T1")]).flat();
    const shared = [begin("T1"), read("T1", 10, "S"), end("T1"), begin("T2"), read("T2", 10, "S"), end("T2")];
    const cases: [Operation[], Operation[]][] = [
      [[], [end("T1"), undo("T1"), goOn("T1"), ...commit("T1"), ...rollBack("T1"), change("T1", "insert", 40)]],
      [[begin("T1")], [...both("T1"), ...commit("T1"), ...rollBack("T1"), read("T1", 30), change("T1", "insert", 60)]],
      [
        [begin("T1"), change("T1", "update", 10), begin("T2"), change("T2", "update", 10)],
        [...both("T1"), ...commit("T1"), read("T1", 10), goOn("T2"), end("T2"), undo("T2"), ...rollBack("T2")],
      ],
      [
        [begin("T1"), change("T1", "update", 10), end("T1"), ...commit("T1")],
        [...rollBack("T1"), ...both("T1"), read("T1", 10), end("T1")],
      ],
      [[snapshot("T1")], [end("T1"), undo("T1"), goOn("T1")]],
      [
        [begin("T1"), ...changes],
        [change("T1", "update", 20), change("T1", "insert", 50)],
      ],
      [[...shared, change("T1", "update", 10)], [change("T2", "update", 10)]],
      [[], [timeOut("T1"), disconnect("T1")]],
      [[begin("T1")], [timeOut("T1"), disconnect("T1")]],
      [
        [begin("T1"), change("T1", "update", 10), begin("T2"), change("T2", "update", 10)],
        [timeOut("T1"), disconnect("T2")],
      ],
      [
        [begin("T1"), change("T1", "update", 10), end("T1"), ...commit("T1")],
        [timeOut("T1"), disconnect("T1")],
      ],
      [
        [
          begin("T1"),
          change("T1", "update", 10),
          end("T1"),
          begin("T2"),
          change("T2", "update", 10),
          ...commit("T1", 5),
        ],
        [timeOut("T2"), disconnect("T2")],
      ],
      [[begin("T1"), read("T1", 10)], both("T1")],
      [[begin("T1"), read("T1", 10)], [restart]],
      [[snapshot("T2")], [restart]],
      [[begin("T1"), change("T1", "update", 10), end("T1"), ...commit("T1", 7)], [restart]],
      [[begin("T1"), change("T1", "update", 10), end("T1"), ...rollBack("T1", 8)], [restart]],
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
