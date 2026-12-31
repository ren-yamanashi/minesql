import { describe, expect, it } from "vite-plus/test";
import { flows, operationOf, rules } from "../../boundary-operate/model-text";
import { ruleTitle } from "../../boundary-operate/rule-title";
import { isInRules } from "../../operate/testing/model-checks";
import { changed } from "../controls";
import { examples } from "../examples";
import { type Conditions, COUNTER, isInsert, OFFSET, RANGE, RECORDS, type Statement, VALUES } from "../server";
import { run } from "./run";
import type { Frame } from "./trace";

const plain = examples[0].conditions;
const conditionsWith = (part: Partial<Conditions>): Conditions => changed(plain, part);

const STATEMENTS = Object.keys(VALUES) as Statement[];
const INSERTS = STATEMENTS.filter((statement) => isInsert(conditionsWith({ statement })));

/** Every choice that the controls of the page allow. */
const EVERY: Conditions[] = STATEMENTS.flatMap((statement) =>
  [1, 10].flatMap((increment) =>
    [false, true].flatMap((isInBegin) =>
      (["commit", "rollback"] as const).map((ending) => conditionsWith({ statement, increment, isInBegin, ending })),
    ),
  ),
);

const last = (frames: Frame[]): Frame => {
  const frame = frames.at(-1);
  if (frame === undefined) throw new Error("no frame");
  return frame;
};
const requestsOf = (frames: Frame[]): string[] => frames.flatMap(({ request }) => (request ? [request.name] : []));
const rulesIn = ({ rules: shown }: Frame): string[] =>
  shown.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`));
const idsOf = ({ server }: Frame): number[] => server.records.map(({ id }) => id);
const asOf = ({ server }: Frame): number[] => server.records.map(({ a }) => a);

/** The values that a statement takes from the counter, by counting up from the offset. */
function valuesFor(increment: number, count: number): number[] {
  let first = OFFSET;
  while (first < COUNTER) first += increment;
  return Array.from({ length: count }, (_, at) => first + at * increment);
}

const RESERVE = "AUTO_INCREMENT の値を予約する";
const ROLL_BACK_STATEMENT = "ステートメントのロールバックを指示する";
const COMMIT = "コミットを指示する";
const ROLL_BACK = "ロールバックを指示する";
const GIVE_END = "範囲の終わりを渡す";
const END_SCAN = "インデックスの走査を終える";

describe("run", () => {
  it("names only the steps, the rules and the operations that the model has", () => {
    // GIVEN
    const framesOf = EVERY.map((conditions) => run(conditions));

    // WHEN
    const missing = framesOf.flatMap((frames) => [
      ...frames.flatMap(({ path }) =>
        path.filter(({ flow, step }) => flows[flow]?.steps[step] === undefined).map(({ step }) => step),
      ),
      ...frames.flatMap(({ rules: shown }) => shown.filter((ref) => !isInRules(rules, ref)).map(({ rule }) => rule)),
      ...frames.flatMap(({ request }) =>
        request?.by === "executor" && operationOf(request.name) === undefined ? [request.name] : [],
      ),
    ]);
    const titles = framesOf.flatMap((frames) => frames.flatMap(({ rules: shown }) => shown.map(({ rule }) => rule)));

    // THEN
    expect(missing).toEqual([]);
    expect(() => titles.map(ruleTitle)).not.toThrow();
  });

  it("passes the steps of the flow in its order, without the end and the commit after an error or in a BEGIN", () => {
    for (const conditions of EVERY) {
      // GIVEN
      const isFailing = conditions.statement === "insert-duplicate";
      const ended = conditions.isInBegin ? ["notify-end", "is-outside:no"] : ["notify-end", "is-outside:yes", "commit"];

      // WHEN
      const steps = run(conditions)
        .flatMap(({ path }) => path.map(({ step, answer }) => (answer === undefined ? step : `${step}:${answer}`)))
        .filter((step) => step !== "access" && step !== "return-row");

      // THEN
      expect(steps).toEqual([
        "is-unused:no",
        "open",
        "return-open-table",
        "notify-start",
        ...(isFailing ? [] : ended),
        "reset",
        "return-to-cache",
      ]);
    }
  });

  it("names the case of each rule that the statement and the increment call for", () => {
    for (const conditions of EVERY) {
      // GIVEN
      const { statement, increment } = conditions;
      const isReserving = isInsert(conditions) && statement !== "insert-explicit";
      const wanted = [
        ...(isReserving ? [`first-value/${increment === 1 ? "cases.1" : "otherwise"}`] : []),
        ...(isReserving ? ["requested-count/rows.1", "next-counter-at-maximum/otherwise"] : []),
        ...(statement === "insert-explicit"
          ? ["advance-by-explicit-value/cases.2", "explicit-value-parameters/rows.2"]
          : []),
        ...(statement === "insert-mixed"
          ? [`advance-by-explicit-value/${increment === 1 ? "cases.2" : "otherwise"}`]
          : []),
        ...(statement === "insert-mixed" ? ["explicit-value-parameters/rows.1"] : []),
        ...(isInsert(conditions) ? ["convert-row/rows.挿入・更新"] : ["convert-row/rows.走査と検索"]),
        ...(isInsert(conditions) ? [] : ["give-range-end/cases.1", "search-mode/rows.以上"]),
        ...(isInsert(conditions) ? [] : ["who-checks-range-end/otherwise", "tell-lock-mode", "locking-read"]),
        ...(statement === "update" ? ["convert-row/rows.挿入・更新", "write-changed-columns"] : []),
      ];

      // WHEN
      const shown = run(conditions).flatMap(rulesIn);
      const parts = (rule: string): string[] => [...new Set(shown.filter((one) => one.startsWith(`${rule}/`)))];

      // THEN
      expect(wanted.filter((one) => !shown.includes(one))).toEqual([]);
      expect(parts("first-value").length).toBeLessThanOrEqual(1);
      expect(parts("advance-by-explicit-value").length).toBeLessThanOrEqual(1);
      expect(parts("explicit-value-parameters").length).toBeLessThanOrEqual(1);
      expect(shown.includes("tell-lock-mode")).toBe(!isInsert(conditions));
    }
  });

  it("gives the rows of an INSERT the values of the examples of the specification", () => {
    // GIVEN
    const many = conditionsWith({ statement: "insert-many" });
    const byTen = conditionsWith({ increment: 10 });
    const explicit = conditionsWith({ statement: "insert-explicit" });

    // WHEN
    const [afterMany, afterTen, afterExplicit] = [many, byTen, explicit].map((conditions) => last(run(conditions)));

    // THEN
    expect([idsOf(afterMany), afterMany.server.counter]).toEqual([[1, 2, 3, 4, 5, 6, 7], 8]);
    expect([idsOf(afterTen), afterTen.server.counter]).toEqual([[1, 2, 3, 4, 11], 21]);
    expect([idsOf(afterExplicit), afterExplicit.server.counter]).toEqual([[1, 2, 3, 4, 20], 21]);
  });

  it("reserves once the values of every row without an id, and moves the counter past them", () => {
    for (const statement of ["insert", "insert-many"] as const) {
      for (const increment of [1, 10]) {
        // GIVEN
        const conditions = conditionsWith({ statement, increment });
        const values = valuesFor(increment, VALUES[statement].length);

        // WHEN
        const frames = run(conditions);

        // THEN
        expect(requestsOf(frames).filter((name) => name === RESERVE)).toHaveLength(1);
        expect(idsOf(last(frames)).slice(RECORDS.length)).toEqual(values);
        expect(last(frames).server.counter).toBe((values.at(-1) ?? 0) + increment);
      }
    }
  });

  it("does not reserve for a row with an id, and uses the offset 0 and the increment 1 for the counter", () => {
    // GIVEN
    const conditions = conditionsWith({ statement: "insert-explicit", increment: 10 });

    // WHEN
    const frames = run(conditions);

    // THEN
    expect(requestsOf(frames)).not.toContain(RESERVE);
    expect(frames.flatMap(rulesIn)).toContain("explicit-value-parameters/rows.2");
    expect(last(frames).server.counter).toBe(21);
  });

  it("takes back the row of a statement that a duplicate key ends, and keeps the counter", () => {
    for (const isInBegin of [false, true]) {
      // GIVEN
      const conditions = conditionsWith({ statement: "insert-duplicate", isInBegin });

      // WHEN
      const frames = run(conditions);
      const at = frames.findIndex(({ request }) => request?.name === ROLL_BACK_STATEMENT);

      // THEN
      expect(frames[at - 1].request?.gives).toEqual({ text: "重複キー", isEnd: true });
      expect([frames[at - 1].read, frames[at - 1].server.transaction.locks]).toEqual([[3], [3]]);
      expect(frames[at].server.transaction.locks).toEqual(isInBegin ? [3] : []);
      expect(idsOf(frames[at - 1])).toEqual([1, 2, 3, 4, 5]);
      expect(idsOf(frames[at])).toEqual([1, 2, 3, 4]);
      expect(frames[at].server.counter).toBe(7);
      expect(frames[at].server.transaction.state).toBe(isInBegin ? "進行中" : "未開始");
      expect(requestsOf(frames)).not.toContain("ステートメントの終わりを知らせる");
      expect(last(frames).server.counter).toBe(7);
    }
  });

  it("updates at the cursor each row that the locking read returns, and stops past the end of the range", () => {
    // GIVEN
    const conditions = conditionsWith({ statement: "update", isInBegin: true });

    // WHEN
    const frames = run(conditions);
    const updates = frames.filter(({ request }) => request?.name === "行を更新する");
    const stopped = frames.find(({ request }) => request?.gives?.isEnd);

    // THEN
    expect(updates.map(({ written }) => written)).toEqual([[2], [3]]);
    expect(updates.map(({ server }) => server.opened?.cursor)).toEqual([2, 3]);
    expect(updates.map(({ server }) => server.rowBuffer)).toEqual([
      { before: { id: 2, a: 20 }, row: { id: 2, a: 120 } },
      { before: { id: 3, a: 30 }, row: { id: 3, a: 130 } },
    ]);
    expect([stopped?.read, stopped?.server.transaction.locks]).toEqual([[4], [2, 3]]);
    expect(stopped?.server.opened?.cursor).toBeUndefined();
    expect(asOf(last(frames))).toEqual([10, 120, 130, 40]);
  });

  it("marks the rows of a DELETE as deleted where they are", () => {
    // GIVEN
    const conditions = conditionsWith({ statement: "delete" });

    // WHEN
    const after = last(run(conditions));

    // THEN
    expect(idsOf(after)).toEqual([1, 2, 3, 4]);
    expect(after.server.records.map(({ isDeleted }) => isDeleted ?? false)).toEqual([false, true, true, false]);
  });

  it("commits at the end of the statement outside of a BEGIN, and at the COMMIT after one", () => {
    // GIVEN
    const outside = run(conditionsWith({ statement: "update" }));
    const inside = run(conditionsWith({ statement: "update", isInBegin: true }));
    const endOf = (frames: Frame[]): number =>
      frames.findIndex(({ request }) => request?.name === "ステートメントの終わりを知らせる");

    // WHEN
    const afterOutside = outside[endOf(outside) + 1];
    const afterInside = inside[endOf(inside) + 1];

    // THEN
    expect(afterOutside.server.transaction).toEqual({ state: "コミット済み", locks: [] });
    expect(afterInside.server.transaction).toEqual({ state: "進行中", locks: [2, 3] });
    expect(inside[0].server.transaction.state).toBe("未開始");
    expect(last(inside).server.transaction).toEqual({ state: "コミット済み", locks: [] });
  });

  it("takes back at a ROLLBACK the changes of the transaction, and not the counter", () => {
    for (const statement of STATEMENTS) {
      for (const increment of [1, 10]) {
        // GIVEN
        const conditions = conditionsWith({ statement, increment, isInBegin: true });

        // WHEN
        const committed = last(run(conditions));
        const rolledBack = last(run({ ...conditions, ending: "rollback" }));

        // THEN
        expect(rolledBack.server.records).toEqual(RECORDS);
        expect(rolledBack.server.counter).toBe(committed.server.counter);
        expect(rolledBack.server.transaction).toEqual({ state: "未開始", locks: [] });
      }
    }
  });

  it("starts the transaction at the first read or write of the table, and holds row locks only in it", () => {
    for (const conditions of EVERY) {
      // GIVEN
      const frames = run(conditions);

      // WHEN
      const started = frames.filter((frame) => rulesIn(frame).includes("start-transaction"));
      const first = frames.find(({ read, written }) => read !== undefined || written !== undefined);
      const locking = frames.filter(({ server }) => server.transaction.locks.length > 0);

      // THEN
      expect(started).toHaveLength(1);
      expect(first?.request?.name).toBe(isInsert(conditions) ? "行を挿入する" : "キーで探す");
      expect(frames[frames.indexOf(started[0]) - 1].server.transaction.state).toBe("未開始");
      expect(started[0].server.transaction.state).toBe("進行中");
      expect(locking.every(({ server }) => server.transaction.state === "進行中")).toBe(true);
    }
  });

  it("uses for an explicit value after a reservation the offset and the increment of that reservation", () => {
    // GIVEN
    const byOne = conditionsWith({ statement: "insert-mixed" });
    const byTen = conditionsWith({ statement: "insert-mixed", increment: 10 });

    // WHEN
    const [afterOne, afterTen] = [byOne, byTen].map((conditions) => last(run(conditions)));

    // THEN
    expect([idsOf(afterOne), afterOne.server.counter]).toEqual([[1, 2, 3, 4, 5, 20], 21]);
    expect([idsOf(afterTen), afterTen.server.counter]).toEqual([[1, 2, 3, 4, 11, 20], 31]);
    expect(requestsOf(run(byTen)).filter((name) => name === RESERVE)).toHaveLength(1);
  });

  it("shows the BEGIN first and the end of the transaction last, and only for a statement after a BEGIN", () => {
    for (const conditions of EVERY) {
      // GIVEN
      const ending = conditions.ending === "commit" ? COMMIT : ROLL_BACK;

      // WHEN
      const frames = run(conditions);
      const begins = frames.filter(({ text }) => text?.startsWith("BEGIN"));
      const endings = requestsOf(frames).filter((name) => name === COMMIT || name === ROLL_BACK);
      const inBegin = frames.map(({ server }) => server.isInBegin);

      // THEN
      if (conditions.isInBegin) {
        expect(begins).toEqual([frames[0]]);
        expect(frames[0].request).toBeUndefined();
        expect(endings).toEqual([ending]);
        expect(last(frames).request?.name).toBe(ending);
        expect(inBegin).toEqual(frames.map((_, at) => at < frames.length - 1));
      } else {
        expect(begins).toEqual([]);
        expect(endings).toEqual([]);
        expect(inBegin).toEqual(frames.map(() => false));
        expect(last(frames).path.map(({ step }) => step)).toEqual(["return-to-cache"]);
      }
    }
  });

  it("asks for the operations of a range scan in their order, and keeps the end of the range from its handing to the end of the scan", () => {
    for (const [statement, write] of [
      ["update", "行を更新する"],
      ["delete", "行を削除する"],
    ] as const) {
      // GIVEN
      const conditions = conditionsWith({ statement });

      // WHEN
      const frames = run(conditions);
      const asked = frames.filter(({ request }) => request?.by === "executor");
      const given = frames.findIndex(({ request }) => request?.name === GIVE_END);
      const ended = frames.findIndex(({ request }) => request?.name === END_SCAN);
      const returning = frames.filter(({ path }) => path.some(({ step }) => step === "return-row"));

      // THEN
      expect(requestsOf(asked)).toEqual([
        "使うインデックスを決める",
        GIVE_END,
        "キーで探す",
        write,
        "次の行を読む",
        write,
        "次の行を読む",
        END_SCAN,
      ]);
      expect(frames.map(({ server }) => server.opened?.rangeEnd)).toEqual(
        frames.map((_, at) => (at >= given && at < ended ? RANGE.high : undefined)),
      );
      expect(returning.map(({ read, request }) => [read, request?.gives?.isEnd ?? false])).toEqual([
        [[2], false],
        [[3], false],
      ]);
    }
  });

  it("shows a rule only at the steps that it is about", () => {
    for (const conditions of EVERY) {
      // GIVEN
      const explicit = VALUES[conditions.statement].flatMap(({ id }) => (id === undefined || id === 0 ? [] : [id]));
      const isAsked = ({ request }: Frame, ...names: string[]): boolean => names.includes(request?.name ?? "");
      const isRowBack = (frame: Frame): boolean =>
        isAsked(frame, "キーで探す", "次の行を読む") && !frame.request?.gives?.isEnd;
      const isExplicitWritten = (frame: Frame): boolean =>
        isAsked(frame, "行を挿入する") &&
        frame.written !== undefined &&
        explicit.includes(frame.server.rowBuffer?.row.id ?? 0);
      const isReservedRow = (frame: Frame): boolean =>
        isAsked(frame, "行を挿入する") && !explicit.includes(frame.server.rowBuffer?.row.id ?? 0);
      const places: Record<string, (frame: Frame) => boolean> = {
        "search-mode": (frame) => isAsked(frame, "キーで探す"),
        "search-by-key-and-move": (frame) => isAsked(frame, "キーで探す"),
        "locking-read": isRowBack,
        "prefetch-reads": isRowBack,
        "who-checks-range-end": isRowBack,
        "lock-past-range-end": (frame) => isAsked(frame, "次の行を読む") && frame.request?.gives?.isEnd === true,
        "forget-cursor": (frame) => isAsked(frame, "次の行を読む") && frame.request?.gives?.isEnd === true,
        "give-range-end": (frame) => isAsked(frame, GIVE_END),
        "detach-range-end": (frame) => isAsked(frame, END_SCAN),
        "write-at-cursor": (frame) => isAsked(frame, "行を更新する", "行を削除する"),
        "write-changed-columns": (frame) => isAsked(frame, "行を更新する"),
        "first-value": (frame) => isAsked(frame, RESERVE),
        "requested-count": (frame) => isAsked(frame, RESERVE),
        "reserve-under-mutex": (frame) => isAsked(frame, RESERVE),
        "next-counter-at-maximum": (frame) => isAsked(frame, RESERVE),
        "next-counter": (frame) => isAsked(frame, RESERVE) || isExplicitWritten(frame),
        "request-reservation": (frame) => isAsked(frame, RESERVE) || isReservedRow(frame),
        "advance-by-explicit-value": isExplicitWritten,
        "explicit-value-parameters": isExplicitWritten,
        "return-error": (frame) => frame.request?.gives?.text === "重複キー",
        autocommit: ({ path }) => path.some(({ step }) => step === "is-outside"),
        "commit-is-engine-commit": (frame) => isAsked(frame, COMMIT),
        "counter-not-rolled-back": (frame) => isAsked(frame, ROLL_BACK, ROLL_BACK_STATEMENT),
        "exclusive-open-table": ({ path }) => path.some(({ step }) => step === "open"),
      };

      // WHEN
      const misplaced = run(conditions).flatMap((frame) =>
        frame.rules.filter(({ rule }) => places[rule] !== undefined && !places[rule](frame)).map(({ rule }) => rule),
      );

      // THEN
      expect(misplaced).toEqual([]);
    }
  });

  it("has the opened table in use from the opening to the return to the table cache", () => {
    for (const conditions of EVERY) {
      // GIVEN
      const frames = run(conditions);

      // WHEN
      const opened = frames.findIndex(({ path }) => path.some(({ step }) => step === "open"));
      const returned = frames.findIndex(({ path }) => path.some(({ step }) => step === "return-to-cache"));

      // THEN
      expect(frames.map(({ server }) => server.isInUse)).toEqual(frames.map((_, at) => at >= opened && at < returned));
      expect(frames.map(({ server }) => server.opened !== undefined)).toEqual(frames.map((_, at) => at >= opened));
    }
  });

  it("keeps in the opened table the offset and the increment of a reservation after the reset", () => {
    for (const statement of INSERTS) {
      // GIVEN
      const conditions = conditionsWith({ statement, increment: 10 });

      // WHEN
      const after = last(run(conditions));

      // THEN
      const reservedWith = statement === "insert-explicit" ? undefined : { offset: OFFSET, increment: 10 };
      expect(after.server.opened?.reservedWith).toEqual(reservedWith);
      expect(after.server.isInUse).toBe(false);
    }
  });
});
