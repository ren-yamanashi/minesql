import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, rules } from "../model-text";
import { ruleTitle } from "../rule-title";
import { type Name, NAMES } from "../scale";
import {
  implicitOwner,
  type Level,
  type Mode,
  queueOf,
  type RowLock,
  type Server,
  startServer,
  SUPREMUM,
} from "../server";
import type { ByRules } from "../testing/by-rules";
import { hasToWait } from "../testing/locks-by-rules";
import { everyOperation, moves, play } from "../testing/play";
import { after, canRun, type Operation, run, runAll } from "./run";
import type { Frame } from "./trace";

const textOf = ({ owner, mode, kind, isWaiting }: RowLock): string =>
  `${owner} ${mode} ${kind}${isWaiting ? " waiting" : ""}`;
const sorted = (keys: readonly number[]): number[] => keys.toSorted((one, other) => one - other);
const waitsOf = (server: Server): Name[] => NAMES.filter((name) => server.transactions[name]?.wait !== undefined);
/** The keys of the records, and the end of the page. */
const keysOf = (server: Server): number[] => [...server.records.map(({ key }) => key), SUPREMUM];

const begin = (by: Name, level: Level = "REPEATABLE READ"): Operation => ({ by, kind: "begin", level });
const read = (by: Name, mode: Mode, from: number, to = from): Operation => ({
  by,
  kind: "statement",
  statement: { kind: "read", mode, from, to },
});
const change = (by: Name, kind: "update" | "delete" | "insert", key: number): Operation => ({
  by,
  kind: "statement",
  statement: { kind, key },
});
const goOn = (by: Name): Operation => ({ by, kind: "continue" });
const commit = (by: Name): Operation => ({ by, kind: "commit" });
const rollBack = (by: Name): Operation => ({ by, kind: "rollback" });
const purge = (key: number): Operation => ({ kind: "purge", key });
const [round, advance]: Operation[] = [{ kind: "round" }, { kind: "advance" }];
/** Leaves the record marked as deleted by a transaction that has ended. */
const deleted = (key: number): Operation[] => [begin("T4"), change("T4", "delete", key), commit("T4")];

/** The rules of each step, in the order in which the step shows them. */
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.map(({ rules: shown = [] }) =>
    shown.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`)).join(" "),
  );

/** The rules of a request that finds no lock of its transaction that is strong enough before a lock that waits. */
const stopsAtWaiting = "stronger-lock-search stronger-lock-stop";

/** The steps of the last operation, after all of them have run. */
function lastOf(list: readonly Operation[]): Frame[] {
  let frames: Frame[] = [];
  for (const operation of list) {
    frames = run(frames.at(-1)?.server ?? startServer(), operation);
    if (frames.length === 0) throw new Error(`cannot run ${JSON.stringify(operation)}`);
  }
  return frames;
}

function transactionOf({ transactions }: ByRules, name: Name) {
  const one = transactions.get(name);
  if (one === undefined) return undefined;
  const { id, changes, weight, isMarked, waits, stopped } = one;
  return { id, changes: changes.length, weight, isMarked, waits, stopped };
}

/** Runs the background thread until it cuts no wait and chooses no victim. */
function settle(server: Server): Server {
  for (let now = server; ;) {
    const next = after(now, [{ kind: "round" }]);
    if (waitsOf(next).length === waitsOf(now).length) return next;
    now = next;
  }
}

// Without `queue-place-reused` and `overtake-creates-lock`, which only 1 or 2 lists reach: the examples below show them
const SCENES: Record<string, string> = {
  "an insertion that waits for a gap lock": "wait-by-kind/rows.14",
  "an insertion that waits for a next-key lock": "wait-by-kind/rows.15",
  "an insertion that meets an insert intention lock": "wait-by-kind/rows.16",
  "a request for the supremum record": "supremum-request",
  "a request that overtakes a waiting exclusive lock": "overtake-waiting-x",
  "a search for a lock that is strong enough that stops at a waiting lock": "stronger-lock-stop",
  "a request that an implicit lock is enough for": "implicit-suffices",
  "an implicit lock that a request makes explicit": "convert-implicit",
  "a gap lock that an inserted record inherits": "inherit-on-insert-kinds/rows.1",
  "a next-key lock that an inserted record inherits": "inherit-on-insert-kinds/rows.2",
  "an insert intention lock that no inserted record inherits": "inherit-on-insert-kinds/rows.3",
  "an insert intention lock that no next record inherits": "inherit-on-remove-kinds/rows.1",
  "a lock that waits for a record that leaves the page": "wait-ends-on-remove",
  "a search for the record again after a wait": "resume-after-wait.search-again",
  "a record that a wait ends on as it was": "resume-after-wait.restore-same",
  "a lock of an unmatched row that READ COMMITTED releases": "rc-release-unmatched",
  "a lock of a delete-marked row that READ COMMITTED releases": "rc-release-delete-marked",
  "a waiting lock that stays, as another one still stops it": "grant.has-conflict:yes",
  "a waiting lock that is granted": "grant.grant",
  "a victim of a deadlock": "victim-rollback",
  "a wait over the limit": "timeout-rollback/otherwise",
  "a transaction that has waited long": "long-waiting",
};

// The tests with random operations can take longer than the default of 5 seconds on a slow machine
describe("run", { timeout: 60_000 }, () => {
  it("reaches every scene in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const lists = await fc.sample(moves, { numRuns: 1000, seed: 1 });

    // WHEN
    const passed = new Set<string>();
    for (const list of lists) {
      play(list, ({ frames }) => {
        for (const shown of rulesOf(frames)) for (const rule of shown.split(" ")) passed.add(rule);
        for (const { flow, step, answer } of frames.flatMap(({ path }) => path))
          passed.add(`${flow}.${step}${answer ? `:${answer}` : ""}`);
      });
    }

    // THEN
    expect(Object.keys(SCENES).filter((scene) => !passed.has(SCENES[scene]))).toEqual([]);
  });

  it("has the records, the queues and the locks that the rules call for", () => {
    return everyOperation(({ now, expected }) => {
      // WHEN
      const queues = keysOf(now).map((key) => [String(key), queueOf(now, key).map(textOf)] as const);
      const objects = NAMES.map((name) => {
        const own = now.locks.filter(({ owner }) => owner === name).toSorted((one, other) => one.no - other.no);
        return [name, own.map((lock) => `${textOf(lock)}: ${sorted(lock.keys).join(" ")}`)];
      });

      // THEN
      expect(now.records.map(({ key, by, isDeleted }) => [key, { by, isDeleted }])).toEqual(
        [...expected.records].sort(([one], [other]) => one - other),
      );
      expect(Object.fromEntries(queues.filter(([, queue]) => queue.length > 0))).toEqual(expected.locks.queues());
      expect(Object.fromEntries(objects)).toEqual(expected.locks.objects());
    });
  });

  it("has the transactions, the waits and the weights that the rules call for", () => {
    return everyOperation(({ now, expected }) => {
      // WHEN
      const transactions = NAMES.map((name) => {
        const one = now.transactions[name];
        if (one === undefined) return undefined;
        const { id, undo, weight, isChecking, wait, paused } = one;
        const waits = wait && { target: wait.target, key: wait.key, since: wait.since, number: wait.reservation };
        const stopped = paused && { statement: paused.statement, key: paused.at, read: paused.returned };
        return { id, changes: undo.length, weight, isMarked: isChecking, waits, stopped };
      });

      // THEN
      expect(transactions).toEqual(NAMES.map((name) => transactionOf(expected, name)));
      expect([now.clock, now.reservations]).toEqual([expected.clock, expected.entered]);
    });
  });

  it("never lets an exclusive lock stand with a lock of another transaction on the same record", () => {
    return everyOperation(({ now }) => {
      for (const { key } of now.records) {
        // GIVEN
        const owner = implicitOwner(now, key);
        const implicit = owner === undefined ? [] : [{ owner, mode: "X" }];

        // WHEN
        const holding = queueOf(now, key).filter(
          ({ isWaiting, kind }) => !isWaiting && (kind === "record" || kind === "next-key"),
        );

        // THEN
        const all = [...implicit, ...holding];
        const owners = new Set(all.map((lock) => lock.owner));
        if (all.some(({ mode }) => mode === "X")) expect(owners.size).toBe(1);
      }
    });
  });

  it("keeps the granted locks of a record before the locks that wait for it", () => {
    return everyOperation(({ now }) => {
      for (const key of keysOf(now)) {
        // GIVEN
        const queue = queueOf(now, key);
        const first = queue.findIndex(({ isWaiting }) => isWaiting);

        // WHEN
        const behind = first < 0 ? [] : queue.slice(first).filter(({ isWaiting }) => !isWaiting);

        // THEN
        expect(behind.map(textOf)).toEqual([]);
      }
    });
  });

  it("stops the search for a lock that is strong enough at a waiting lock whenever it finds none before one", () => {
    return everyOperation(({ frames, before }) => {
      frames.forEach((frame, at) => {
        const searched = frame.path.find(
          ({ flow, step }) => flow === "request-row-lock" && step === "has-stronger-lock",
        );
        if (searched === undefined) return;

        // GIVEN the queue that the request finds
        const [key] = frame.focus?.keys ?? [];
        const waiting = queueOf(frames[at - 1]?.server ?? before, key).find(({ isWaiting }) => isWaiting);

        // WHEN
        const shown = rulesOf([frame])[0].split(" ");

        // THEN
        const isStopped = searched.answer === "no" && waiting !== undefined;
        expect(shown.includes("stronger-lock-stop")).toBe(isStopped);
        if (waiting !== undefined && isStopped) {
          expect(frame.note).toContain(`${waiting.owner} の待っている`);
          expect(frame.note).toContain("に達したので、見るのを止める。");
        }
      });
    });
  });

  it("has a transaction wait for one lock at most, and for one who holds or waits for what stops it", () => {
    return everyOperation(({ now }) => {
      for (const name of NAMES) {
        // GIVEN
        const waiting = now.locks.filter(({ owner, isWaiting }) => owner === name && isWaiting);
        const wait = now.transactions[name]?.wait;

        // WHEN
        const [lock] = waiting;

        // THEN
        expect(waiting.length).toBe(wait === undefined ? 0 : 1);
        if (wait === undefined) continue;
        const queue = queueOf(now, wait.key);
        const ahead = queue.slice(0, queue.indexOf(lock));
        const stopping = ahead.filter((held) => hasToWait({ ...lock, key: wait.key }, held));
        expect(lock.keys).toEqual([wait.key]);
        expect(stopping.map(({ owner }) => owner)).toContain(wait.target);
      }
    });
  });

  it("keeps the rows of a range that a REPEATABLE READ transaction has read", async () => {
    await fc.assert(
      fc.property(moves, (list) => {
        // GIVEN
        const seen: { name: Name; id: number; from: number; to: number; rows: string[] }[] = [];
        const rowsOf = (server: Server, id: number, name: Name, from: number, to: number): string[] => {
          const own = server.transactions[name]?.undo.map(({ key }) => key) ?? [];
          return server.records
            .filter(({ key, isDeleted }) => key >= from && key <= to && !isDeleted && !own.includes(key))
            .map(({ key, by }) => `${key} by ${by === id ? "itself" : by}`);
        };

        play(list, ({ operation, before, now }) => {
          // WHEN
          const kept = seen.filter(({ name, id }) => now.transactions[name]?.id === id);

          // THEN
          for (const { name, id, from, to, rows } of kept) {
            const own = now.transactions[name]!.undo.map(({ key }) => key);
            const others = rows.filter((row) => !own.includes(Number.parseInt(row)));
            expect(rowsOf(now, id, name, from, to)).toEqual(others);
          }
          if (operation.kind !== "statement" && operation.kind !== "continue") return;
          const { by: name } = operation;
          const { id, level, paused } = now.transactions[name]!;
          const statement =
            operation.kind === "statement" ? operation.statement : before.transactions[name]!.paused!.statement;
          if (statement.kind !== "read" || level !== "REPEATABLE READ" || paused !== undefined) return;
          const { from, to } = statement;
          seen.push({ name, id, from, to, rows: rowsOf(now, id, name, from, to) });
        });
      }),
      { numRuns: 1000 },
    );
  });

  it("returns every row of the range once, from the smallest key", () => {
    return everyOperation(({ operation, frames, now }) => {
      // GIVEN
      if (operation.kind !== "statement" || operation.statement.kind !== "read") return;
      const { from, to } = operation.statement;
      if (now.transactions[operation.by]?.paused !== undefined) return;

      // WHEN
      const read = [...(frames.at(-1)?.result ?? "").matchAll(/レコード (\d+)/g)].map(([, key]) => Number(key));

      // THEN
      const rows = now.records.filter(({ key, isDeleted }) => key >= from && key <= to && !isDeleted);
      expect(read).toEqual(rows.map(({ key }) => key));
    });
  });

  it("searches for the record again only when a record has left the page during the wait", async () => {
    await fc.assert(
      fc.property(moves, (list) => {
        // GIVEN
        const changed = new Map<Name, boolean>();

        play(list, ({ operation, frames, before, now }) => {
          // WHEN
          const answers = frames
            .flatMap(({ path }) => path)
            .filter(({ flow, step }) => flow === "resume-after-wait" && step === "is-same-count")
            .map(({ answer }) => answer);

          // THEN
          const isSearch =
            operation.kind === "continue" && before.transactions[operation.by]?.paused?.statement.kind !== "insert";
          expect(answers).toEqual(isSearch ? [changed.get(operation.by) ? "no" : "yes"] : []);

          const hasLeft = before.records.some(({ key }) => now.records.every((record) => record.key !== key));
          for (const name of NAMES) {
            const paused = now.transactions[name]?.paused;
            const isNew = paused !== before.transactions[name]?.paused;
            changed.set(name, !isNew && (changed.get(name) === true || hasLeft));
          }
        });
      }),
      { numRuns: 1000 },
    );
  });

  it("leaves no cycle once the background thread cuts no wait and chooses no victim", () => {
    return everyOperation(({ operation, now, expected }) => {
      // GIVEN
      if (operation.kind !== "round" && expected.cycles().length === 0) return;

      // WHEN
      const settled = settle(now);

      // THEN
      for (const name of waitsOf(settled)) {
        let at: Name | undefined = name;
        for (let step = 0; step < NAMES.length; step += 1) at = at && settled.transactions[at]?.wait?.target;
        expect(at).toBeUndefined();
      }
    });
  });

  it("keeps the granted locks of a transaction whose wait it cuts, and none of a victim", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "round") return;
      const over = waitsOf(before).filter((name) => before.clock + 1 - before.transactions[name]!.wait!.since > 50);
      const lockedBy = (server: Server, name: Name): string[] =>
        server.locks.filter(({ owner, isWaiting }) => owner === name && !isWaiting).map(textOf);

      for (const name of NAMES) {
        // WHEN
        const isVictim = before.transactions[name] !== undefined && now.transactions[name] === undefined;

        // THEN
        if (isVictim) {
          expect(now.locks.filter(({ owner }) => owner === name)).toEqual([]);
          expect(now.records.filter(({ by }) => by === before.transactions[name]?.id)).toEqual([]);
        } else if (over.includes(name) && now.transactions[name]?.paused === undefined) {
          expect(lockedBy(now, name)).toEqual(expect.arrayContaining(lockedBy(before, name)));
        }
      }
    });
  });

  it("leaves an empty lock table once every transaction has ended", async () => {
    await fc.assert(
      fc.property(moves, (list) => {
        // GIVEN
        let server = play(list, () => {});

        // WHEN
        while (Object.keys(server.transactions).length > 0) {
          // A statement whose wait has ended goes on first, and may wait again
          const ends = NAMES.flatMap((by): Operation[] => [
            { by, kind: "rollback" },
            { by, kind: "continue" },
          ]);
          server = after(server, [ends.find((one) => canRun(server, one)) ?? { kind: "round" }]);
        }

        // THEN
        expect(server.locks).toEqual([]);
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

  it("runs every example to what its title says", () => {
    // WHEN
    const results = examples.map(({ title, server, operations }) => {
      const frames = runAll(server, operations);
      const { locks } = frames.at(-1)!.server;
      return [title, frames.at(-1)!.result, locks.map((lock) => `${textOf(lock)}: ${lock.keys.join(" ")}`).sort()];
    });

    // THEN
    expect(results).toEqual([
      [
        "範囲の読み取りが挿入を待たせる",
        "T2 は待っている。待ちの相手は T1",
        ["T1 X gap: 30", "T1 X next-key: 20", "T2 X insert-intention waiting: 30"],
      ],
      [
        "暗黙のロックを通常の行ロックに変える",
        "T2 は待っている。待ちの相手は T1",
        ["T1 X record: 25", "T2 X record waiting: 25"],
      ],
      [
        "後から待ったトランザクションに先に付与する",
        "T1 の行ロックは、すべて解放された",
        ["T2 X record waiting: 10", "T3 X record: 10", "T3 X record: 20", "T4 X record waiting: 20"],
      ],
      [
        "2 つの更新がデッドロックになる",
        "T2 を犠牲者にして、トランザクション全体を戻した",
        ["T1 X record: 10", "T1 X record: 20"],
      ],
      [
        "共有のロックを持つ 2 つの更新がデッドロックになる",
        "T2 を犠牲者にして、トランザクション全体を戻した",
        ["T1 S record: 20", "T1 X record: 20"],
      ],
      [
        "同じキーの挿入がデッドロックになる",
        "T3、T2 の待ちが輪になった。バックグラウンドスレッドを 1 周させると見つかる",
        [
          "T2 S gap: 30",
          "T2 S record: ",
          "T2 X insert-intention waiting: 30",
          "T3 S gap: 30",
          "T3 S record: ",
          "T3 X insert-intention waiting: 30",
        ],
      ],
      [
        "待ちの上限を越えても、行ロックは残る",
        "上限を越えた待ちを打ち切った",
        ["T1 X record: 20", "T2 X record: ", "T2 X record: 10"],
      ],
      [
        "レコードが消えても、ギャップを守り続ける",
        "T3 は待っている。待ちの相手は T2",
        ["T2 X gap: 30", "T2 X next-key: ", "T3 X insert-intention waiting: 30"],
      ],
    ]);
  });

  it("shows at each step of the examples the rules that the step follows", () => {
    // GIVEN
    // The shared lock that the transaction has on the record is not enough for the exclusive one that the update asks for
    const waitsWithShared =
      "read-lock-mode read-lock-kind/rows.1 mode-strength conflict-check mode-compatibility/rows.3 wait-by-kind/rows.1 enqueue-waiting return-lock-wait queue-place";
    // The other transaction waits on the record by then, and the search for a lock that is strong enough stops there
    const waitsBehindWaiting = waitsWithShared.replace("mode-strength", `${stopsAtWaiting} mode-strength`);
    const waitsForGap = (mode: string) =>
      `locks-by-statement/rows.5 kind-conflict/rows.3 conflict-check ${mode} wait-by-kind/rows.14 enqueue-waiting return-lock-wait queue-place`;

    // WHEN
    const shown = examples.map(({ title, server, operations }) => [title, rulesOf(runAll(server, operations))]);

    // THEN
    expect(Object.fromEntries(shown)).toEqual({
      範囲の読み取りが挿入を待たせる: [waitsForGap("mode-compatibility/rows.4"), "latch-before-wait wake-thread"],
      暗黙のロックを通常の行ロックに変える: [
        "implicit-clustered convert-implicit queue-place",
        "read-lock-mode read-lock-kind/rows.1 conflict-check mode-compatibility/rows.4 wait-by-kind/rows.1 enqueue-waiting return-lock-wait queue-place",
        "",
        "latch-before-wait wake-thread",
      ],
      後から待ったトランザクションに先に付与する: [
        "",
        "release-at-end",
        "grant-on-release",
        "grant-compare-granted-only",
        "mode-compatibility/rows.4 wait-by-kind/rows.1 wake-thread-on-grant",
      ],
      "2 つの更新がデッドロックになる": [
        "thread-interval round-order",
        "one-outgoing-edge",
        "one-outgoing-edge",
        "weight initial-weight/otherwise cycle-weight-unpublished",
        "confirm-candidate/rows.1 same-slot",
        "victim",
        "victim-weight publish-weight",
        "cancel-waiting",
        "wait-error victim-rollback",
        "implicit-clustered",
        // The lock whose wait has ended, and then the one on the record
        "release-at-end",
        "release-at-end",
        "grant-on-release",
        "",
      ],
      "共有のロックを持つ 2 つの更新がデッドロックになる": [
        waitsWithShared,
        "",
        "latch-before-wait wake-thread",
        waitsBehindWaiting,
        "",
        "latch-before-wait wake-thread",
        "thread-interval round-order",
        "one-outgoing-edge",
        "one-outgoing-edge",
        "weight initial-weight/otherwise cycle-weight-unpublished",
        "confirm-candidate/rows.1 same-slot",
        "victim",
        "victim-weight publish-weight",
        "cancel-waiting",
        // The lock of T1 still waits, since T2 has its shared lock until it is rolled back
        "grant-on-cancel",
        "grant-compare-order mode-compatibility/rows.3 wait-by-kind/rows.1",
        "wait-error victim-rollback",
        "release-at-end",
        "release-at-end",
        "grant-on-release",
        "same-transaction-no-conflict",
      ],
      同じキーの挿入がデッドロックになる: [
        "inherit-on-remove inherit-on-remove-kinds/rows.2 wait-ends-on-remove inherit-order queue-place",
        "implicit-clustered",
        // The gap lock that the next record has inherited, and then the lock of the record that is gone
        "release-at-end",
        "release-at-end",
        "insert-retry",
        waitsForGap("mode-compatibility/rows.3"),
        "latch-before-wait wake-thread",
        "insert-retry",
        waitsForGap("mode-compatibility/rows.3"),
        "latch-before-wait wake-thread",
      ],
      "待ちの上限を越えても、行ロックは残る": [
        "lock-config/rows.1",
        "lock-config/rows.1 cancel-waiting wait-error timeout-rollback/otherwise",
        "thread-interval round-order",
        "",
      ],
      "レコードが消えても、ギャップを守り続ける": [
        "inherit-on-remove queue-place",
        waitsForGap("mode-compatibility/rows.4"),
        "latch-before-wait wake-thread",
      ],
    });
  });

  it("shows the rules of the states that come up seldom", () => {
    // GIVEN
    const enters = ["", "latch-before-wait wake-thread"];
    const had = "stronger-lock-search stronger-lock-match mode-strength";
    const checks =
      "duplicate-check duplicate-check-locks/rows.1 duplicate-check-shared constraint-check-mark locks-by-statement/rows.6";
    const readsInCommitted = "read-lock-mode read-committed-record-only locks-by-statement/rows.3";
    const cases: Record<string, [Operation[], string[], string[]]> = {
      "a row past the range, in READ COMMITTED": [
        [begin("T1", "READ COMMITTED"), read("T1", "X", 15, 25)],
        [
          `${readsInCommitted} queue-place`,
          "read-committed-record-only locks-by-statement/rows.3 lock-per-page",
          "rc-release-unmatched",
        ],
        ["T1 X record: 20"],
      ],
      "a key that no record has, in READ COMMITTED": [
        [begin("T1", "READ COMMITTED"), read("T1", "X", 25)],
        ["read-lock-kind/rows.4"],
        [],
      ],
      "a key past the last record, in READ COMMITTED": [
        [begin("T1", "READ COMMITTED"), read("T1", "X", 45)],
        ["read-committed-record-only"],
        [],
      ],
      "a row marked as deleted, in READ COMMITTED": [
        [...deleted(20), begin("T1", "READ COMMITTED"), read("T1", "X", 20)],
        [`${readsInCommitted} queue-place`, "rc-release-delete-marked"],
        ["T1 X record: "],
      ],
      "a lock taken again after its record was released": [
        [...deleted(20), begin("T1", "READ COMMITTED"), read("T1", "X", 20), read("T1", "X", 30)],
        [`${readsInCommitted} lock-per-page`],
        ["T1 X record: 30"],
      ],
      "a lock granted after a wait, in READ COMMITTED": [
        [
          begin("T1", "READ COMMITTED"),
          begin("T2"),
          read("T2", "X", 30),
          read("T1", "X", 15, 25),
          commit("T2"),
          goOn("T1"),
        ],
        ["", `${readsInCommitted} ${had} stronger-lock-kinds/rows.2`, "rc-keep-waited"],
        ["T1 X record: 20", "T1 X record: 30"],
      ],
      "a row that was marked as deleted during the wait, in READ COMMITTED": [
        [
          begin("T1"),
          begin("T2", "READ COMMITTED"),
          change("T1", "delete", 20),
          read("T2", "X", 20),
          commit("T1"),
          goOn("T2"),
        ],
        ["", `${readsInCommitted} lock-per-page`, "rc-keep-waited"],
        ["T2 X record: 20"],
      ],
      "a lock of an earlier statement past the range, in READ COMMITTED": [
        [begin("T1", "READ COMMITTED"), read("T1", "X", 30), read("T1", "X", 15, 25)],
        [`${readsInCommitted} lock-per-page`, "read-committed-record-only locks-by-statement/rows.3 lock-per-page"],
        ["T1 X record: 30 20"],
      ],
      "a request for a row whose changer has a lock on it": [
        [begin("T1"), begin("T2"), change("T1", "update", 20), read("T2", "X", 20)],
        [
          "convert-implicit-held read-lock-mode read-lock-kind/rows.1 conflict-check mode-compatibility/rows.4 wait-by-kind/rows.1 enqueue-waiting return-lock-wait queue-place",
          ...enters,
        ],
        ["T1 X record: 20", "T2 X record waiting: 20"],
      ],
      "a second change of a row": [
        [begin("T1"), change("T1", "update", 20), change("T1", "update", 20)],
        [
          "convert-implicit-held read-lock-mode read-lock-kind/rows.1 lock-per-page",
          "convert-implicit-held lock-per-page implicit-suffices",
          "modified-implicit",
        ],
        ["T1 X record: 20"],
      ],
      "a waiting lock that the own lock stops": [
        [begin("T1"), begin("T2"), read("T1", "S", 10), read("T2", "X", 10), read("T1", "X", 10)],
        [
          `read-lock-mode read-lock-kind/rows.1 ${stopsAtWaiting} overtake-waiting-x same-transaction-no-conflict queue-place`,
        ],
        ["T1 S record: 10", "T1 X record: 10", "T2 X record waiting: 10"],
      ],
      "an insertion that overtakes a waiting lock": [
        [
          ...deleted(20),
          begin("T1"),
          begin("T2"),
          read("T1", "S", 20),
          change("T2", "update", 20),
          change("T1", "insert", 20),
        ],
        [
          `${checks} ${had} stronger-lock-kinds/rows.1`,
          `${stopsAtWaiting} overtake-waiting-x same-transaction-no-conflict overtake-creates-lock queue-place`,
          "modified-implicit",
        ],
        ["T1 S next-key: 20", "T1 X record: 20", "T2 X next-key waiting: 20"],
      ],
      "two locks on the end of the page": [
        [begin("T1"), begin("T2"), read("T1", "X", 45, 49), read("T2", "X", 45, 49)],
        ["read-lock-mode read-lock-kind/rows.8 supremum-request queue-place"],
        ["T1 X next-key: Infinity", "T2 X next-key: Infinity"],
      ],
      "a conflict with a waiting lock": [
        [begin("T1"), begin("T2"), begin("T3"), read("T1", "S", 10), read("T2", "X", 10), read("T3", "S", 10)],
        [
          `read-lock-mode read-lock-kind/rows.1 ${stopsAtWaiting} conflict-check conflict-counts-waiting mode-compatibility/rows.2 wait-by-kind/rows.1 enqueue-waiting return-lock-wait queue-place`,
          ...enters,
        ],
        ["T1 S record: 10", "T2 X record waiting: 10", "T3 S record waiting: 10"],
      ],
      "a wait cut in front of another": [
        [
          begin("T1"),
          begin("T2"),
          begin("T3"),
          read("T1", "S", 10),
          read("T2", "X", 10),
          round,
          round,
          read("T3", "S", 10),
          advance,
          round,
        ],
        [
          "lock-config/rows.1 cancel-waiting wait-error timeout-rollback/otherwise",
          "grant-on-cancel weight-before-publish",
          "mode-compatibility/rows.1",
          "thread-interval round-order",
          "",
        ],
        ["T1 S record: 10", "T2 X record: ", "T3 S record: 10"],
      ],
      "a removal under a lock of READ COMMITTED": [
        [
          ...deleted(20),
          begin("T1", "READ COMMITTED"),
          begin("T2"),
          read("T2", "X", 20),
          read("T1", "X", 20),
          purge(20),
        ],
        ["inherit-on-remove read-committed-inherit wait-ends-on-remove queue-place"],
        ["T1 X record: ", "T2 X gap: 30", "T2 X next-key: "],
      ],
      "a removal before the end of the page": [
        [...deleted(40), begin("T1"), read("T1", "X", 40), purge(40)],
        ["inherit-on-remove supremum-next-key"],
        ["T1 X next-key: Infinity"],
      ],
      "a removal under the check of a duplicate, in READ COMMITTED": [
        [
          ...deleted(20),
          begin("T3"),
          change("T3", "insert", 20),
          begin("T1", "READ COMMITTED"),
          change("T1", "insert", 20),
          rollBack("T3"),
          purge(20),
        ],
        ["inherit-on-remove read-committed-inherit constraint-check-mark queue-place"],
        ["T1 S gap: 30", "T1 S record: "],
      ],
      "an insertion into a gap that it protects itself": [
        [begin("T1"), read("T1", "X", 25), change("T1", "insert", 25)],
        [
          "locks-by-statement/rows.5 same-transaction-no-conflict",
          "modified-implicit inherit-on-insert inherit-on-insert-kinds/rows.1",
        ],
        ["T1 X gap: 30 25"],
      ],
      "a record under a stronger lock": [
        [begin("T1"), read("T1", "X", 10, 20), read("T1", "S", 20)],
        [`read-lock-mode read-lock-kind/rows.1 ${had} stronger-lock-kinds/rows.1`],
        ["T1 X next-key: 20", "T1 X record: 10"],
      ],
      "a range over an own record lock": [
        [begin("T1"), read("T1", "X", 20), read("T1", "S", 15, 25)],
        [
          "read-lock-mode read-lock-kind/otherwise locks-by-statement/rows.2 next-key-record-first next-key-add-gap add-gap-no-wait queue-place",
          "read-lock-kind/rows.5",
        ],
        ["T1 S gap: 20 30", "T1 X record: 20"],
      ],
      "an insertion over a record marked as deleted": [
        [...deleted(20), begin("T1"), change("T1", "insert", 20)],
        [`${checks} queue-place`, "same-transaction-no-conflict implicit-suffices", "modified-implicit"],
        ["T1 S record: 20"],
      ],
      "an insertion of a key that is there": [
        [begin("T1"), change("T1", "insert", 20)],
        [`${checks} queue-place`, ""],
        ["T1 S record: 20"],
      ],
    };

    for (const [title, [list, steps, locks]] of Object.entries(cases)) {
      // WHEN
      const frames = lastOf(list);
      const now = frames.at(-1)!.server;

      // THEN
      expect([title, rulesOf(frames)]).toEqual([title, steps]);
      expect([title, now.locks.map((lock) => `${textOf(lock)}: ${lock.keys.join(" ")}`).sort()]).toEqual([
        title,
        locks,
      ]);
    }
  });

  it("chooses a victim in each of two cycles, and rolls both back", () => {
    // GIVEN
    const own: Operation[] = NAMES.flatMap((name, at) => [begin(name), read(name, "X", 10 * (at + 1))]);
    const crossed = [read("T1", "X", 20), read("T2", "X", 10), read("T3", "X", 40), read("T4", "X", 30)];

    // WHEN
    const frames = lastOf([...own, ...crossed, round]);

    // THEN
    const { server } = frames.at(-1)!;
    expect(frames.flatMap(({ result = [] }) => result)).toEqual([
      "T2、T4 を犠牲者にして、トランザクション全体を戻した",
    ]);
    expect(Object.keys(server.transactions)).toEqual(["T1", "T3"]);
    expect(waitsOf(server)).toEqual([]);
  });

  it("chooses the transaction with the smaller sum, although it began to wait first", () => {
    // GIVEN
    const changes = [change("T1", "update", 10), change("T1", "update", 30), change("T2", "update", 20)];
    const list = [begin("T1"), begin("T2"), ...changes, change("T2", "update", 10), change("T1", "update", 20), round];

    // WHEN
    const frames = lastOf(list);

    // THEN
    // T1 has two changes and two locks, and T2 one change and two locks
    expect(frames.flatMap(({ note = "" }) => (note.startsWith("和は") ? [note] : []))).toEqual([
      "和は、輪の並びの順に T2 = 3、T1 = 4",
    ]);
    expect(Object.keys(frames.at(-1)!.server.transactions)).toEqual(["T1"]);
  });

  it("counts a lock without a record for the sum of the victim", () => {
    // GIVEN
    // T2 has released the only record of its shared lock
    const released = [...deleted(40), begin("T1"), begin("T2", "READ COMMITTED"), read("T2", "S", 40)];
    const changes = [change("T1", "update", 10), change("T2", "update", 20)];
    const list = [...released, ...changes, change("T1", "update", 20), change("T2", "update", 10), round];

    // WHEN
    const frames = lastOf(list);

    // THEN
    // Both have one change, a lock on a record and one that waits. Without the shared lock, T2 would be the last of two
    expect(frames.flatMap(({ note = "" }) => (note.startsWith("和は") ? [note] : []))).toEqual([
      "和は、輪の並びの順に T1 = 3、T2 = 4",
    ]);
    expect(Object.keys(frames.at(-1)!.server.transactions)).toEqual(["T2"]);
  });

  it("puts a lock whose wait has ended before the waiting ones when it is taken again", () => {
    // GIVEN
    // T3 waits for the record that T1 has inserted, after T2 has begun to wait for T3, and the record goes away
    const waits = [begin("T1"), begin("T2"), begin("T3"), change("T1", "insert", 25), read("T3", "S", 10)];
    const ended = [...waits, read("T2", "X", 10), read("T3", "X", 25), rollBack("T1"), goOn("T3")];

    // WHEN
    const before = after(startServer(), ended);
    const frames = run(before, read("T3", "X", 10));
    const now = frames.at(-1)!.server;

    // THEN
    expect(before.locks.filter(({ keys }) => keys.length === 0).map(textOf)).toEqual(["T3 X record"]);
    expect(queueOf(now, 10).map(textOf)).toEqual(["T3 X record", "T3 S record", "T2 X record waiting"]);
    expect(now.locks.length).toBe(before.locks.length);
    expect(rulesOf(frames)).toEqual([
      `read-lock-mode read-lock-kind/rows.1 ${stopsAtWaiting} overtake-waiting-x same-transaction-no-conflict queue-place-reused`,
    ]);
  });

  it("says that the shared lock of a transaction is not enough when its update has to wait", () => {
    // GIVEN
    const shared = [begin("T1"), begin("T2"), read("T1", "S", 20), read("T2", "S", 20)];

    // WHEN
    const frames = run(after(startServer(), shared), change("T1", "update", 20));

    // THEN
    expect(frames[0]?.note).toBe(
      "T1 が持つ S のレコードロックは、X の要求には足りない。T2 の S のレコードロックと衝突する。待ちの相手は T2",
    );
  });

  it("names no lock of the transaction as not enough when the transaction holds none on the record", () => {
    // GIVEN
    const shared = [begin("T1"), begin("T2"), read("T2", "S", 20)];

    // WHEN
    const frames = run(after(startServer(), shared), change("T1", "update", 20));

    // THEN
    expect(frames[0]?.note).toBe("T2 の S のレコードロックと衝突する。待ちの相手は T2");
  });

  it("stops the search for a lock that is strong enough at the first lock that waits", () => {
    // GIVEN
    // T2 waits behind the shared lock of T1
    const waiting = [begin("T1"), begin("T2"), begin("T3"), read("T1", "S", 20), change("T2", "update", 20)];

    // WHEN
    const frames = run(after(startServer(), waiting), read("T3", "S", 20));

    // THEN
    expect(frames[0]?.note).toBe(
      "T3 が十分に強いロックを持つかを、待機キューの先頭から見る。T2 の待っている X のレコードロックに達したので、見るのを止める。T2 の待っている X のレコードロックと衝突する。待ちの相手は T2",
    );
  });

  it("says where the search stops also when the transaction ID that the change writes is lock enough", () => {
    // GIVEN
    // T2 waits to insert before the record 20, whose gap T3 has locked
    const others = [begin("T2"), begin("T3"), read("T3", "S", 15), change("T2", "insert", 15)];

    // WHEN
    const frames = run(after(startServer(), [...deleted(20), begin("T1"), ...others]), change("T1", "insert", 20));

    // THEN
    const stops =
      "T1 が十分に強いロックを持つかを、待機キューの先頭から見る。T2 の待っている X の挿入意図ロックに達したので、見るのを止める。";
    expect(frames.slice(0, 2).map(({ note }) => note)).toEqual([
      `${stops}レコード 20 に、待つ必要のあるロックは無い`,
      `${stops}変更で書くトランザクション ID が暗黙のロックになるので、行ロックは作らない`,
    ]);
  });

  it("does not reach the lock that waits when a lock of the transaction before it is strong enough", () => {
    // GIVEN
    const waiting = [begin("T1"), begin("T2"), read("T1", "X", 20), change("T2", "update", 20)];

    // WHEN
    const frames = run(after(startServer(), waiting), read("T1", "S", 20));

    // THEN
    expect(frames[0]?.note).toBe("T1 は、レコード 20 に X のレコードロックを既に持っている");
    expect(rulesOf(frames)[0]).toBe(
      "read-lock-mode read-lock-kind/rows.1 stronger-lock-search stronger-lock-match mode-strength stronger-lock-kinds/rows.2",
    );
  });

  it("puts a new lock at the head of the queue when it is granted, and at the end when it waits", () => {
    // GIVEN
    const granted = [begin("T1"), begin("T2"), begin("T3"), read("T1", "S", 10), read("T2", "S", 10)];
    const waiting = [...granted, read("T3", "X", 10)];

    // WHEN
    const queues = [granted, waiting].map((list) => queueOf(after(startServer(), list), 10).map(textOf));

    // THEN
    expect(queues).toEqual([
      ["T2 S record", "T1 S record"],
      ["T2 S record", "T1 S record", "T3 X record waiting"],
    ]);
  });

  it("has a record inherit several locks from the head of the queue, each to the head of its own", () => {
    // GIVEN
    const removal = [...deleted(20), begin("T1"), begin("T2"), read("T1", "S", 20), read("T2", "S", 20), purge(20)];
    const insertion = [begin("T1"), read("T1", "S", 25, 30), read("T1", "X", 25, 30), change("T1", "insert", 25)];

    // WHEN
    const [removed, inserted] = [removal, insertion].map(lastOf);

    // THEN
    // The queue of the record was T2, T1 in the one, and X, S in the other
    expect(queueOf(removed.at(-1)!.server, 30).map(textOf)).toEqual(["T1 S gap", "T2 S gap"]);
    expect(rulesOf(removed)).toEqual(["inherit-on-remove inherit-order queue-place"]);
    expect(queueOf(inserted.at(-1)!.server, 25).map(textOf)).toEqual(["T1 S gap", "T1 X gap"]);
    expect(rulesOf(inserted).at(-1)).toBe(
      "modified-implicit inherit-on-insert inherit-on-insert-kinds/rows.2 inherit-order queue-place",
    );
  });

  it("raises the weight of a transaction once more than twice as many as wait have begun to wait after it", () => {
    // GIVEN
    // T3 waits for T4 and is granted, while T2 goes on waiting for T1
    const turn = [begin("T3"), begin("T4"), read("T4", "X", 20), read("T3", "X", 20)];
    const passed = [...turn, commit("T4"), goOn("T3"), commit("T3")];
    const waiting = [begin("T1"), begin("T2"), read("T1", "X", 10), read("T2", "X", 10)];
    const equal = [...waiting, ...passed, ...passed, ...turn, round];
    const over = [...waiting, ...passed, ...passed, ...passed, ...turn, round];

    // WHEN
    const [before, raised] = [equal, over].map((list) => lastOf(list).at(-1)!.server.transactions);

    // THEN
    // T2 has the number 0 and two transactions wait, so that 0 + 2 × 2 is not under 4 reservations, but under 5
    expect([before.T2?.weight, before.T3?.weight]).toEqual([1, 1]);
    expect([raised.T2?.weight, raised.T3?.weight]).toEqual([2, 1]);
  });

  it("grants the heavier of two transactions first when both weigh more than 1", () => {
    // GIVEN
    // T2 waits long for T1, and T3, which begins to wait for T1 after it, has T4 wait
    const turn = [begin("T3"), begin("T4"), read("T4", "X", 20), read("T3", "X", 20)];
    const passed = [...turn, commit("T4"), goOn("T3"), commit("T3")];
    const waiting = [begin("T1"), begin("T2"), read("T1", "X", 10), read("T2", "X", 10)];
    const behind = [begin("T3"), begin("T4"), read("T3", "X", 40), read("T3", "X", 10), read("T4", "X", 40)];
    const list = [...waiting, ...passed, ...passed, ...passed, ...passed, ...behind, round];

    // WHEN
    const frames = lastOf([...list, commit("T1")]);

    // THEN
    // Three transactions wait, which T2 weighs, and T3 weighs 1 and the 1 of T4
    expect(frames.flatMap(({ note = "" }) => (note.includes("重み") ? [note] : []))).toEqual([
      "T2 (重み 3)、T3 (重み 2)",
    ]);
    const { transactions } = frames.at(-1)!.server;
    expect([transactions.T2?.wait, transactions.T3?.wait?.target]).toEqual([undefined, "T2"]);
  });

  it("publishes the weights of a cycle only after it has chosen the victim", () => {
    // GIVEN
    const own = [begin("T1"), begin("T2"), begin("T3"), read("T1", "X", 10), read("T2", "X", 20)];
    const list = [...own, read("T1", "X", 20), read("T2", "X", 10), read("T3", "X", 10), round];

    // WHEN
    const frames = lastOf(list);

    // THEN
    const weightsAt = (rule: string) => {
      const { server } = frames.find(({ rules: shown }) => shown?.some((one) => one.rule === rule))!;
      return (["T1", "T2", "T3"] as const).map((name) => server.transactions[name]?.weight);
    };
    expect(weightsAt("cycle-weight-unpublished")).toEqual([0, 0, 1]);
    expect(weightsAt("victim")).toEqual([0, 0, 1]);
    // T1 weighs its own 1 and the 1 of T3
    expect(weightsAt("victim-weight")).toEqual([2, 0, 1]);
  });

  it("does nothing for an operation that cannot run", () => {
    // GIVEN
    const waiting = after(startServer(), [begin("T1"), begin("T2"), read("T1", "X", 10), read("T2", "X", 10)]);
    const refused: Operation[] = [
      begin("T1"),
      commit("T2"),
      rollBack("T2"),
      read("T2", "S", 20),
      goOn("T1"),
      goOn("T2"),
      commit("T3"),
      purge(10),
      purge(15),
      read("T1", "S", 20, 10),
      change("T1", "insert", 50),
    ];

    // WHEN
    const frames = [
      ...refused.flatMap((operation) => run(waiting, operation)),
      ...[round, advance].flatMap((operation) => run(startServer(), operation)),
    ];

    // THEN
    expect(frames).toEqual([]);
  });
});
