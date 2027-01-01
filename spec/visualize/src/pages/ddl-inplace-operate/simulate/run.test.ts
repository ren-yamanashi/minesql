import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { flows, rules } from "../../ddl-log-operate/model-text";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { ruleTitle } from "../rule-title";
import type { Name } from "../scale";
import { entryText, isOfIndex, isRebuild, isUnique, type Server, startServer, type Statement } from "../server";
import { rulesOf, toLogged } from "../testing/frames";
import { everyOperation, moves, play } from "../testing/play";
import { after, canRun, type Operation, operationText, run, runAll } from "./run";
import type { Frame } from "./trace";

const advance: Operation = { kind: "advance" };
const times = (count: number): Operation[] => Array.from({ length: count }, () => advance);
const insert = (by: Name, key: number, value: number): Operation => ({ by, kind: "insert", key, value });
const update = (by: Name, key: number, value: number): Operation => ({ by, kind: "update", key, value });
const updateId = (by: Name, key: number, newKey: number): Operation => ({ by, kind: "update id", key, newKey });
const remove = (by: Name, key: number): Operation => ({ by, kind: "delete", key });
const commit = (by: Name): Operation => ({ by, kind: "commit" });
const rollBack = (by: Name): Operation => ({ by, kind: "roll back" });

/** The steps of the flows, with one for the frames in a row that each write or apply a record of the row log. */
const passedOf = (frames: readonly Frame[]): Pick<Frame, "path">[] => {
  const steps = frames.flatMap(({ path }) => path);
  return [{ path: steps.filter(({ step }, at) => step !== steps[at - 1]?.step) }];
};

/** The entries that have no delete mark. */
const liveOf = ({ index, newTable }: Server): string[] =>
  (index?.entries ?? newTable?.entries ?? []).filter(({ isDeleted }) => !isDeleted).map((entry) => entryText(entry));

/** The state of the one record that this DDL has in the DDL log. */
const logStateOf = ({ ddlLog }: Server): string => ddlLog.at(0)?.state ?? "none";

const SCENES: Record<string, string> = {
  "a DML before the index is there": "no index",
  "a full block": "spill-row-log",
  "a row log that reaches its limit": "row-log-limit",
  "a record that is applied": "apply-row-log/rows.1",
  "a DML that writes to the row log": "write-by-index-state/rows.2",
  "a DML that writes to the finished index": "write-by-index-state/rows.1",
  "a DML after the build was given up": "write-by-index-state/rows.3",
  "a DML after the index was dropped": "write-by-index-state/rows.4",
  "a DDL that is rolled back": "index-states/rows.4",
  "a DDL that is committed": "transaction-sync",
  "an insertion during a rebuild": "row-log-records/rows.1",
  "an update during a rebuild": "row-log-records/rows.2",
  "a deletion during a rebuild": "row-log-records/rows.3",
  "an update of the primary key during a rebuild": "moved during a rebuild",
  "a rollback of an update of the primary key during a rebuild": "moved back during a rebuild",
  "an update of the primary key during an index creation": "moved during an index creation",
  "an update of the primary key to that of a deleted row": "moved to a deleted row",
  "a rebuild in the order of the scan": "keep-scan-order",
  "a rebuild that is applied": "apply-row-log/rows.2",
  "a rebuild that swaps the tables": "commit-rebuild",
  "a rebuild that is rolled back": "record-contents/rows.6",
  "a rebuild that fails": "failed rebuild",
  "a rebuild that applies the rest": "applied rest",
  "a record for the index of the new table": "apply-to-every-index",
  "a unique index that a record gives a value twice": "taken in the index",
  "a new table that a record gives a value twice": "taken in the new table",
  "the rest of the row log that gives a value twice": "taken in the rest",
  "a build of an index that finds a value twice": "twice in the build of the index",
  "a build of an index of a new table that finds a value twice": "twice in the build of the new table",
  "a DML that gives the finished index a value twice": "marked by insert",
  "a rollback that gives the finished index a value twice": "marked by roll back",
  "a DDL that finds the mark in the commit phase": "failed by the mark",
  "a DML after the mark": "written after the mark",
  "a read that uses the index": "usable-index/rows.1",
  "a read that cannot use the index": "unusable-index-error/rows.2",
  "a read that sees the row log but not the DDL": "sees only the row log",
};

// The tests with random operations can take longer than the default of 5 seconds on a slow machine
describe("run", { timeout: 60_000 }, () => {
  it("reaches every scene in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const lists = await fc.sample(moves, { numRuns: 1000, seed: 1 });

    // WHEN
    const passed = new Set<string>();
    for (const list of lists) {
      const movers = new Set<Name>();
      play(list, ({ operation, frames, before, now }) => {
        for (const shown of rulesOf(frames)) for (const rule of shown.split(" ")) passed.add(rule);
        if (operation.kind !== "advance" && now.next === "prepare") passed.add("no index");
        if (now.next === "roll back" && now.newTable !== undefined) passed.add("failed rebuild");
        if (now.next === "committed" && (before.rowLog?.memory ?? []).length > 0) passed.add("applied rest");
        if (rulesOf(frames).some((shown) => shown.startsWith("apply-duplicate-key"))) {
          passed.add(`taken in the ${now.newTable === undefined ? "index" : "new table"}`);
          if (before.next === "commit") passed.add("taken in the rest");
        }
        const isOfRule = (rule: string): boolean => rulesOf(frames).some((shown) => shown.includes(rule));
        if (isOfRule("build-duplicate-key"))
          passed.add(`twice in the build of the ${now.newTable === undefined ? "index" : "new table"}`);
        if (isOfRule("mark-duplicate-key"))
          passed.add(operation.kind === "advance" ? "failed by the mark" : `marked by ${operation.kind}`);
        if (operation.kind === "update id" && before.rowLog !== undefined) {
          passed.add(`moved during ${before.index === undefined ? "a rebuild" : "an index creation"}`);
          if (before.rows.some(({ key }) => key === operation.newKey)) passed.add("moved to a deleted row");
        }
        if (operation.kind === "update id") movers.add(operation.by);
        if (operation.kind === "commit") movers.delete(operation.by);
        if (operation.kind === "roll back" && movers.delete(operation.by) && before.newTable !== undefined)
          passed.add("moved back during a rebuild");
        const isMarked = before.next === "commit" && before.index?.isCorrupted === true;
        if (isMarked && operation.kind === "update") passed.add("written after the mark");
        const { rowLogId, isVisible, isRowLogIdVisible } = now.reader?.usability ?? {};
        if (rowLogId !== undefined && !isVisible && isRowLogIdVisible) passed.add("sees only the row log");
      });
    }

    // THEN
    expect(Object.keys(SCENES).filter((scene) => !passed.has(SCENES[scene]))).toEqual([]);
  });

  it("has the rows that the changes and the rollbacks call for", () => {
    return everyOperation(({ now, expected }) => {
      // WHEN
      const rows = now.rows.filter(({ isDeleted }) => !isDeleted).map(({ key, value, by }) => [key, value, by]);

      // THEN
      const called = [...expected.rows].map(([key, { value, by }]) => [key, value, by]);
      expect(rows.toSorted(([one], [other]) => one - other)).toEqual(called.toSorted(([one], [other]) => one - other));
      expect(Object.values(now.transactions).filter((one) => one !== undefined)).toHaveLength(expected.open.size);
    });
  });

  it("writes to the row log and its file what the rules call for", () => {
    return everyOperation(({ now, expected }) => {
      // GIVEN
      expect(now.index?.state).toBe(expected.state);
      expect(now.index?.isCorrupted ?? false).toBe(expected.isCorrupted);
      expect(now.rowLog !== undefined).toBe(expected.isLogging);
      if (now.rowLog === undefined) {
        // THEN
        expect(expected.isLogging).toBe(false);
        return;
      }

      // WHEN
      const file = now.rowLog.blocks.map((block) => block.map(toLogged));

      // THEN
      expect(file).toEqual(expected.blocks.file);
      expect(now.rowLog.memory.map(toLogged)).toEqual(expected.blocks.memory);
      expect(now.index?.isCorrupted ?? now.rowLog.hasError).toBe(expected.isOver);
    });
  });

  it("has the entries that the scan, the applied blocks and the later changes call for", () => {
    return everyOperation(({ now, expected }) => {
      // WHEN
      const live = liveOf(now);

      // THEN
      expect(live.toSorted()).toEqual([...expected.entries].toSorted());
    });
  });

  it("has an entry for each row and no other in a finished index without a mark, in the order of the index", () => {
    return everyOperation(({ now }) => {
      // GIVEN
      if (now.index?.state !== "完了" || now.index.isCorrupted) return;
      const rows = now.rows.filter(({ isDeleted }) => !isDeleted);

      // THEN
      const order = rows.toSorted((one, other) => one.value - other.value || one.key - other.key);
      expect(liveOf(now)).toEqual(order.map(({ value, key }) => `(${value}, ${key})`));
    });
  });

  it("says that the DDL failed at the step that fails it, and at no other", () => {
    return everyOperation(({ before, frames, now }) => {
      // GIVEN
      const isFailure = now.next === "roll back" && before.next !== "roll back";

      // THEN
      expect(frames.at(-1)?.result?.startsWith("DDL が失敗した") ?? false).toBe(isFailure);
    });
  });

  it("has no value twice in a unique index at any step", () => {
    return everyOperation(({ frames, now }) => {
      // GIVEN
      if (!isUnique(now.statement)) return;

      // THEN
      for (const { server } of frames) {
        const values = liveOf(server).map((entry) => entry.split(",")[0]);
        expect(new Set(values).size).toBe(values.length);
      }
    });
  });

  it("writes the ID of the transaction into the records of an insertion alone", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (!("by" in operation) || now.rowLog === undefined || before.rowLog === undefined) return;
      const all = ({ blocks, memory }: NonNullable<Server["rowLog"]>) => [...blocks.flat(), ...memory];
      const added = all(now.rowLog).slice(all(before.rowLog).length);
      const id = (now.transactions[operation.by] ?? before.transactions[operation.by])?.id;

      // THEN
      for (const { kind, by } of added.filter(isOfIndex)) expect(by).toBe(kind === "挿入" ? id : undefined);
    });
  });

  it("does not touch the rows with a step of the DDL", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "advance") return;

      // THEN
      expect(now.transactions).toEqual(before.transactions);
      // The last step of a rebuild puts the new table in the place of the old one
      if (isRebuild(now.statement) && now.next === "committed") return;
      expect(now.rows).toEqual(before.rows);
    });
  });

  it("keeps the records that undo the preparation until the DDL ends", () => {
    return everyOperation(({ now }) => {
      // THEN
      const isGoing = now.next !== "prepare" && now.next !== "committed" && now.next !== "rolled back";
      expect(logStateOf(now)).toBe(isGoing ? "deleted" : "none");
      const kinds = isRebuild(now.statement)
        ? ["ファイルの削除", "内部形式の破棄", "B+Tree の解放"]
        : ["B+Tree の解放"];
      // The new table has one more B+Tree, that of its index on c
      if (now.statement === "add column and unique index") kinds.push("B+Tree の解放");
      expect(now.ddlLog.map(({ kind }) => kind)).toEqual(isGoing ? kinds : []);
      // The log is empty before the DDL, whose records get the IDs from 1
      expect(now.ddlLog.map(({ id }) => id)).toEqual(isGoing ? kinds.map((_, at) => at + 1) : []);
    });
  });

  it("has written the pages of the bulk load by the time it applies the row log", () => {
    return everyOperation(({ now }) => {
      // GIVEN the steps before which there are loaded pages. A DDL that has failed keeps those of the step that failed
      const at = now.next === "roll back" ? now.failedAt : now.next;
      const isLoadedByScan = now.statement === "add column and unique index" && (at === "sort" || at === "load");

      // THEN
      expect((now.index ?? now.newTable)?.isDirty ?? false).toBe(at === "flush" || isLoadedByScan);
    });
  });

  it("gives a transaction an ID that no row and no other transaction has", () => {
    return everyOperation(({ now }) => {
      // WHEN
      const open = Object.values(now.transactions).flatMap((one) => (one === undefined ? [] : [one.id]));

      // THEN
      expect(new Set(open).size).toBe(open.length);
      for (const id of [...open, ...now.rows.map(({ by }) => by)]) expect(id).toBeLessThan(now.nextId);
    });
  });

  it("shows only what the model has, and the result at the last step alone", () => {
    return everyOperation(({ frames }) => {
      // WHEN
      const shown = frames.flatMap(({ rules: own = [] }) => own);

      // THEN
      expect(missingEdgesIn(flows, passedOf(frames))).toEqual([]);
      expect(shown.filter((ref) => !isInRules(rules, ref))).toEqual([]);
      expect(shown.map(({ rule }) => ruleTitle(rule))).not.toContain("");
      expect(frames.map(({ result }) => result !== undefined)).toEqual(frames.map((_, at) => at === frames.length - 1));
      // A step shows the figure of a rule once
      for (const { rules: own = [] } of frames) expect(new Set(own.map(({ rule }) => rule)).size).toBe(own.length);
    });
  });

  it.each<[string, Server, Operation]>([
    ["inserts a row that is there", startServer(), insert("T1", 10, 5)],
    ["updates a row that is not there", startServer(), update("T1", 80, 5)],
    ["updates a row to the value that it has", startServer(), update("T1", 10, 45)],
    ["moves a row to the id of another row", startServer(), updateId("T1", 10, 20)],
    ["moves a row to the id that it has", startServer(), updateId("T1", 10, 10)],
    ["moves a row that is not there", startServer(), updateId("T1", 80, 50)],
    ["moves a deleted row", after(startServer(), [remove("T1", 10)]), updateId("T1", 10, 50)],
    [
      "moves a row that an open transaction changed",
      after(startServer(), [update("T1", 10, 5)]),
      updateId("T2", 10, 50),
    ],
    [
      "moves a row to the id of a row that an open transaction deleted",
      after(startServer(), [remove("T1", 10)]),
      updateId("T2", 20, 10),
    ],
    [
      "moves a row whose value has an entry of a row that an open transaction changed, in a finished unique index",
      after(startServer("add unique index"), [
        ...[...times(6), update("T1", 20, 28), commit("T1"), insert("T2", 50, 15), commit("T2")],
        update("T1", 20, 38),
      ]),
      updateId("T2", 50, 60),
    ],
    ["deletes a row that is deleted", after(startServer(), [remove("T1", 10)]), remove("T1", 10)],
    ["changes a row that an open transaction changed", after(startServer(), [update("T1", 10, 5)]), remove("T2", 10)],
    ["commits a transaction that has not started", startServer(), commit("T1")],
    ["rolls back a transaction that has not started", startServer(), rollBack("T1")],
    ["prepares while a transaction is open", after(startServer(), [remove("T1", 10)]), advance],
    ["commits the DDL while a transaction is open", after(startServer(), [...times(6), remove("T1", 10)]), advance],
    ["goes on after the DDL has ended", after(startServer(), times(7)), advance],
    [
      "takes the value of a row that an open transaction inserted, from a finished unique index",
      after(startServer("add unique index"), [...times(6), insert("T1", 50, 18)]),
      insert("T2", 60, 18),
    ],
    [
      "takes the value that a row had before an open transaction changed it, from a finished unique index",
      after(startServer("add unique index"), [...times(6), update("T1", 20, 28)]),
      insert("T2", 50, 15),
    ],
    [
      "takes a value of a unique index after the DDL has ended",
      after(startServer("add unique index"), times(7)),
      update("T1", 20, 45),
    ],
    [
      "changes a row while a DDL that failed in the commit phase is not rolled back",
      after(startServer("add unique index"), [...times(6), update("T1", 20, 45), commit("T1"), advance]),
      remove("T1", 10),
    ],
    [
      "takes a value of the unique index of a rebuilt table",
      after(startServer("add column and unique index"), times(7)),
      insert("T1", 50, 45),
    ],
  ])("does nothing for an operation that %s", (_, server, operation) => {
    // WHEN
    const frames = run(server, operation);

    // THEN
    expect(canRun(server, operation)).toBe(false);
    expect(frames).toEqual([]);
  });

  it.each<[string, Server, Operation]>([
    ["a value that is there, for an index that is not unique", startServer(), insert("T1", 50, 45)],
    [
      "a value that is there, during the creation of a unique index",
      after(startServer("add unique index"), [advance]),
      insert("T1", 50, 45),
    ],
    [
      "a value that a rollback can bring back, during a rebuild",
      after(startServer("add column and unique index"), [advance, update("T1", 20, 28)]),
      insert("T2", 50, 15),
    ],
    [
      "a value that the transaction itself took from another row, in a finished unique index",
      after(startServer("add unique index"), [...times(6), update("T1", 20, 28)]),
      insert("T1", 50, 15),
    ],
    [
      "a value that a deleted row had, after the DDL has ended",
      after(startServer("add unique index"), [...times(7), remove("T1", 20), commit("T1")]),
      insert("T2", 50, 15),
    ],
    [
      "the id of a row that was deleted",
      after(startServer(), [remove("T1", 10), commit("T1")]),
      updateId("T2", 20, 10),
    ],
    [
      "the id of a row that the transaction itself deleted",
      after(startServer(), [remove("T1", 10)]),
      updateId("T1", 20, 10),
    ],
    [
      "a new id for a row whose value stays in a unique index, after the DDL has ended",
      after(startServer("add unique index"), times(7)),
      updateId("T1", 20, 60),
    ],
    ["a value that is there, before a unique index", startServer("add unique index"), insert("T1", 50, 45)],
    [
      "a value that is there, in a finished unique index",
      after(startServer("add unique index"), times(6)),
      update("T1", 20, 45),
    ],
    [
      "a value of an open transaction, in a finished unique index that has the mark",
      after(startServer("add unique index"), [...times(6), insert("T1", 50, 18), update("T1", 20, 45)]),
      insert("T2", 60, 18),
    ],
    [
      "a change of a row while a DDL that failed before the commit phase is not rolled back",
      after(startServer("add unique index"), [update("T1", 20, 45), commit("T1"), ...times(3)]),
      remove("T1", 10),
    ],
  ])("offers %s", (_, server, operation) => {
    // THEN
    expect(canRun(server, operation)).toBe(true);
  });

  describe("examples", () => {
    const of = (title: string): Frame[] => {
      const example = examples.find((one) => one.title === title);
      if (example === undefined) throw new Error(`no example ${title}`);
      return runAll(example.server, example.operations);
    };
    const lastOf = (frames: readonly Frame[]): Server => frames.at(-1)?.server ?? startServer();

    it("runs every operation of every example", () => {
      for (const { server, operations } of examples)
        operations.reduce((now, operation) => {
          // THEN
          expect(canRun(now, operation)).toBe(true);
          return after(now, [operation]);
        }, server);
    });

    it("takes the changes during the build from the row log", () => {
      // WHEN
      const frames = of("構築の途中の変更を、行ログから適用する");

      // THEN
      const [loaded] = frames.filter(({ path }) => path.some(({ step }) => step === "bulk-load"));
      expect(liveOf(loaded.server)).toEqual(["(15, 20)", "(25, 40)", "(35, 30)", "(45, 10)"]);
      expect(liveOf(lastOf(frames))).toEqual(["(18, 50)", "(25, 40)", "(28, 20)", "(35, 30)", "(45, 10)"]);
      expect(lastOf(frames).next).toBe("committed");
      const write = "write-by-index-state/rows.2 row-log-of-index";
      expect(rulesOf(frames)).toEqual([
        "inplace-phases transaction-start",
        "prepare-ddl-log write-by-operation/rows.2",
        "allocate-row-log one-row-log index-states/rows.2",
        "",
        `${write} row-log-records/rows.5`,
        `${write} row-log-records/rows.4`,
        "spill-row-log",
        "inplace-phases",
        "usable-index",
        "",
        `${write} row-log-records/rows.4`,
        "",
        "",
        "",
        "bulk-load-no-redo",
        "flush-before-apply",
        "",
        "apply-row-log/rows.1 apply-by-record/rows.5",
        "apply-row-log/rows.1 apply-by-record/rows.4",
        "apply-row-log/rows.1 apply-by-record/rows.4",
        "index-states/rows.1",
        "inplace-phases",
        "apply-row-log/rows.1",
        "",
        "transaction-sync write-by-operation/rows.2",
      ]);
    });

    it("fails the DDL when it applies a row log that has reached its limit", () => {
      // WHEN
      const frames = of("行ログが上限に達し、DDL が失敗する");

      // THEN
      const states = frames.map(({ server }) => server.index?.state);
      const reached = frames.findIndex(({ server }) => server.index?.isCorrupted);
      expect(rulesOf(frames)[reached]).toBe("row-log-limit row-log-limit-error/rows.1");
      expect(frames[reached].server.rowLog?.blocks).toHaveLength(3);
      expect(states[reached]).toBe("作成中");
      expect(rulesOf(frames).slice(reached + 1)).toEqual([
        "",
        "write-by-index-state/rows.2 row-log-limit skip-corrupted-index",
        "",
        "inplace-phases",
        "usable-index",
        "",
        "bulk-load-no-redo",
        "flush-before-apply",
        "",
        "row-log-limit row-log-limit-error/rows.1 fail-apply-of-index index-states/rows.3",
        "write-by-operation/rows.2",
        "replay-after-commit record-contents/rows.1 replay-free-tree replay-one-by-one index-states/rows.4",
      ]);
      expect(frames.map(({ server }) => logStateOf(server)).slice(-3)).toEqual(["deleted", "left", "none"]);
      expect(lastOf(frames).next).toBe("rolled back");
      expect(lastOf(frames).rows.map(({ key, value, isDeleted }) => [key, value, isDeleted])).toEqual([
        [10, 48, false],
        [20, 18, false],
        [30, 38, true],
        [40, 28, false],
      ]);
    });

    it("fails the creation of a unique index at the first record that gives it a value twice", () => {
      // WHEN
      const frames = of("c の値が途中で重なり、UNIQUE インデックスの作成が失敗する");

      // THEN the rows have no value twice at the end, but (25, 20) comes before (25, 40) goes
      const failed = frames.findIndex(({ server }) => server.next === "roll back");
      expect(rulesOf(frames).slice(failed - 1)).toEqual([
        "apply-row-log/rows.1 apply-by-record/rows.5",
        "apply-duplicate-key fail-apply-of-index index-states/rows.3",
        "write-by-operation/rows.2",
        "replay-after-commit record-contents/rows.1 replay-free-tree replay-one-by-one index-states/rows.4",
      ]);
      expect(liveOf(frames[failed].server)).toEqual(["(25, 40)", "(35, 30)", "(45, 10)"]);
      expect(frames[failed].focus?.entries).toEqual([{ value: 25, key: 40 }]);
      expect(frames[failed].path.map(({ step }) => step)).toEqual(["apply-row-log"]);
      expect(frames[failed].server).toMatchObject({
        rowLog: undefined,
        failedAt: "apply",
        index: { state: "中止", isCorrupted: true },
      });
      const values = lastOf(frames).rows.map(({ value }) => value);
      expect(values).toEqual([45, 25, 35, 28]);
    });

    it("fails the creation of a unique index whose collected entries have a value twice", () => {
      // WHEN
      const frames = of("DDL の前から c の値が重なり、UNIQUE インデックスの作成が失敗する");

      // THEN
      const failed = frames.findIndex(({ server }) => server.next === "roll back");
      expect(rulesOf(frames).slice(failed)).toEqual([
        "build-duplicate-key fail-build-of-index index-states/rows.3",
        "write-by-operation/rows.2",
        "replay-after-commit record-contents/rows.1 replay-free-tree replay-one-by-one index-states/rows.4",
      ]);
      expect(frames[failed].path.map(({ step }) => step)).toEqual(["sort"]);
      expect(frames[failed].focus?.entries?.map((entry) => entryText(entry))).toEqual(["(25, 20)", "(25, 40)"]);
      expect(frames[failed].server).toMatchObject({
        rowLog: undefined,
        failedAt: "sort",
        index: { state: "中止", isCorrupted: true },
      });
      expect(lastOf(frames)).toMatchObject({ next: "rolled back", buildFile: undefined });
      expect(lastOf(frames).rows.map(({ value }) => value)).toEqual([45, 25, 35, 25]);
    });

    it("fails the DDL in the commit phase when a DML has given the finished index a value twice", () => {
      // WHEN
      const frames = of("UNIQUE インデックスができた後に c の値が重なり、DDL がコミットの段で失敗する");

      // THEN the update goes on, and leaves its delete mark in the index and no new entry
      expect(rulesOf(frames)).toEqual([
        "",
        "write-by-index-state/rows.1",
        "write-by-index-state/rows.1 mark-duplicate-key",
        "",
        "inplace-phases",
        "mark-duplicate-key",
        "write-by-operation/rows.2",
        "replay-after-commit record-contents/rows.1 replay-free-tree replay-one-by-one index-states/rows.4",
      ]);
      expect(frames[2].server.index).toMatchObject({ state: "完了", isCorrupted: true });
      expect(frames[2].focus?.entries).toEqual([{ value: 25, key: 40 }]);
      expect(liveOf(frames[2].server)).toEqual(["(25, 40)", "(35, 30)", "(45, 10)"]);
      expect(frames[5].server).toMatchObject({ next: "roll back", failedAt: "commit" });
      expect(lastOf(frames).next).toBe("rolled back");
      expect(lastOf(frames).rows.map(({ value }) => value)).toEqual([45, 25, 35, 25]);
    });

    it("marks the finished index when a rollback brings a value back that another row has taken", () => {
      // WHEN
      const frames = of("UNIQUE インデックスができた後のロールバックで、c の値が重なる");

      // THEN
      const marked = frames.findIndex(({ server }) => server.index?.isCorrupted);
      expect(rulesOf(frames)[marked]).toBe("write-by-index-state/rows.1 mark-duplicate-key");
      expect(frames[marked].focus?.entries).toEqual([{ value: 15, key: 50 }]);
      expect(lastOf(frames)).toMatchObject({ next: "rolled back", failedAt: "commit" });
      expect(lastOf(frames).rows.map(({ key, value }) => [key, value])).toEqual([
        [10, 45],
        [20, 15],
        [30, 35],
        [40, 25],
        [50, 15],
      ]);
    });

    it("writes the way back of a rollback to the row log too", () => {
      // WHEN
      const frames = of("行ログに書いた変更をロールバックする");

      // THEN
      const [filled] = frames.filter(({ server }) => server.rowLog?.blocks.length === 2);
      expect(filled.server.rowLog?.blocks).toEqual([
        [
          { kind: "削除", value: 15, key: 20 },
          { kind: "挿入", value: 28, key: 20, by: 102 },
        ],
        [
          { kind: "削除", value: 28, key: 20 },
          { kind: "挿入", value: 15, key: 20, by: 102 },
        ],
      ]);
      expect(liveOf(lastOf(frames))).toEqual(["(15, 20)", "(25, 40)", "(35, 30)", "(45, 10)"]);
      expect(lastOf(frames).index?.state).toBe("完了");
    });

    it("undoes the change of the index before that of the row", () => {
      // WHEN
      const frames = of("行ログに書いた変更をロールバックする");

      // THEN
      const undone = frames.findIndex(({ text }) => text === "クラスタ化インデックスの行を、変更の前に戻す");
      expect(rulesOf(frames.slice(undone - 3, undone + 1))).toEqual([
        "write-by-index-state/rows.2 row-log-of-index row-log-records/rows.5",
        "write-by-index-state/rows.2 row-log-of-index row-log-records/rows.4",
        "spill-row-log",
        "",
      ]);
      expect(frames[undone - 1].server.rows.find(({ key }) => key === 20)?.value).toBe(28);
      expect(frames[undone].server.rows.find(({ key }) => key === 20)?.value).toBe(15);
    });

    it("writes to the B+Tree once the row log is applied", () => {
      // WHEN
      const frames = of("適用を終えた後の変更は、B+Tree に書く");

      // THEN
      expect(rulesOf(frames).slice(0, 4)).toEqual([
        "index-states/rows.1",
        "",
        "write-by-index-state/rows.1",
        "write-by-index-state/rows.1",
      ]);
      expect(lastOf(frames).index?.entries).toEqual([
        { value: 15, key: 20, isDeleted: true },
        { value: 25, key: 40 },
        { value: 28, key: 20 },
        { value: 35, key: 30 },
        { value: 45, key: 10 },
      ]);
    });
  });

  it("changes the clustered index twice before the index on c when the id of a row changes", () => {
    // GIVEN
    const creating = after(startServer(), [advance]);

    // WHEN
    const frames = run(creating, updateId("T1", 20, 60));

    // THEN
    const write = "write-by-index-state/rows.2 row-log-of-index";
    expect(rulesOf(frames)).toEqual([
      "",
      "",
      `${write} row-log-records/rows.5`,
      `${write} row-log-records/rows.4`,
      "spill-row-log",
    ]);
    expect(frames[0].note).not.toContain("行ログ");
    expect(frames[1].note).toBe("id 60 の行に、id 20 の行の c の値 15 を入れる");
    expect(frames.at(-1)?.server.rowLog?.blocks).toEqual([
      [
        { kind: "削除", value: 15, key: 20 },
        { kind: "挿入", value: 15, key: 60, by: 102 },
      ],
    ]);
    expect(operationText(creating, updateId("T1", 20, 60))).toBe("T1 が id 20 の行の id を 60 に更新する");
  });

  it("scans the rows as the preparation left them", () => {
    // GIVEN rows that a transaction changed after the preparation and has committed
    const server = after(startServer(), [advance, remove("T1", 10), insert("T1", 50, 55), commit("T1")]);

    // WHEN
    const [, scanned] = run(server, advance);

    // THEN
    expect(scanned.server.buildFile?.entries.map((entry) => entryText(entry))).toEqual([
      "(45, 10)",
      "(15, 20)",
      "(35, 30)",
      "(25, 40)",
    ]);
  });

  it("does not scan a row that was deleted before the preparation", () => {
    // WHEN
    const [, scanned] = runAll(after(startServer(), [remove("T1", 10), commit("T1"), advance]), [advance]);

    // THEN
    expect(scanned.server.buildFile?.entries.map(({ key }) => key)).toEqual([20, 30, 40]);
  });

  it("names the steps of the flows that each phase of the DDL passes", () => {
    // WHEN
    const phases = times(7).map((_, at) => run(after(startServer(), times(at)), advance));

    // THEN
    const stepsOf = (frames: readonly Frame[]): string[] =>
      frames.flatMap(({ path }) =>
        path.map(({ flow, step, answer }) => `${flow}.${step}${answer ? `:${answer}` : ""}`),
      );
    expect(phases.map(stepsOf)).toEqual([
      ["inplace.instruct-prepare", "inplace.is-rebuild:no", "inplace.create-btree", "inplace.allocate-row-log"],
      ["inplace.instruct-main", "inplace.build", "build-index.is-order-kept:no", "build-index.scan"],
      ["build-index.sort"],
      ["build-index.bulk-load"],
      ["build-index.flush-pages", "build-index.is-mark-skipped:no", "build-index.write-load-mark"],
      [],
      ["inplace.instruct-commit", "inplace.apply-rest", "inplace.write-ddl-log", "inplace.is-rebuilt:no"],
    ]);
  });

  it("sorts the collected entries in the order of the index", () => {
    // WHEN
    const [scanned, sorted] = [2, 3].map((count) => after(startServer(), times(count)).buildFile);

    // THEN
    expect(scanned?.isSorted).toBe(false);
    expect(sorted?.isSorted).toBe(true);
    expect(sorted?.entries.map((entry) => entryText(entry))).toEqual(["(15, 20)", "(25, 40)", "(35, 30)", "(45, 10)"]);
  });

  it("writes the pages of the bulk load before it applies the row log", () => {
    // WHEN
    const [loaded, flushed] = runAll(after(startServer(), times(3)), times(2));

    // THEN
    expect([loaded, flushed].map(({ server }) => server.index?.isDirty)).toEqual([true, false]);
  });

  it("names the row log and the index at a commit only while the DDL keeps the row log", () => {
    // GIVEN
    const before = after(startServer("add index"), [update("T1", 20, 28)]);
    const during = after(startServer("add index"), [advance, update("T1", 20, 28)]);

    // WHEN
    const notes = [before, during].map((server) => run(server, commit("T1"))[0].note);

    // THEN
    expect(notes).toEqual([undefined, "コミットでは、行ログにも、作るインデックスにも書かない"]);
  });

  it("shows the state of the index that a DML after a failure finds", () => {
    // GIVEN a DDL that has failed
    const updates = [update("T1", 10, 48), update("T1", 20, 18), update("T1", 30, 38), update("T1", 40, 28)];
    const failed = after(startServer(), [advance, ...updates, commit("T1"), ...times(5)]);

    // WHEN
    const [, , stopped] = run(failed, update("T1", 10, 55));
    const [, dropped] = runAll(after(failed, [advance]), [remove("T1", 10)]);

    // THEN
    expect(rulesOf([stopped, dropped])).toEqual([
      "write-by-index-state/rows.3 skip-corrupted-index",
      "write-by-index-state/rows.4 skip-corrupted-index",
    ]);
  });

  it("writes nothing to an index that has the mark, neither at a DML nor at a rollback", () => {
    return everyOperation(({ operation, before, frames, now }) => {
      // GIVEN
      if (operation.kind === "advance" || before.index?.isCorrupted !== true) return;

      // THEN
      expect(now.index).toEqual(before.index);
      expect(now.rowLog).toEqual(before.rowLog);
      const changes = "by" in operation ? (before.transactions[operation.by]?.changes.length ?? 0) : 0;
      const isWrite = operation.kind === "roll back" ? changes > 0 : "key" in operation;
      expect(rulesOf(frames).some((shown) => shown.includes("skip-corrupted-index"))).toBe(isWrite);
    });
  });

  const taken = [insert("T2", 50, 15), commit("T2")];
  it.each<[string, string, Operation[]]>([
    ["a DML", "DML ", [...times(6), update("T1", 20, 45), commit("T1")]],
    ["a DML that was rolled back since", "DML ", [...times(6), update("T1", 20, 45), rollBack("T1")]],
    ["a rollback", "ロールバック", [advance, update("T1", 20, 28), ...times(6), ...taken, rollBack("T1")]],
  ])("says that %s gave the finished index a value twice, and leaves the rows as they are", (_, maker, operations) => {
    // GIVEN
    const start = startServer("add unique index");
    const marks = runAll(start, operations).filter(({ rules: own = [] }) =>
      own.some(({ rule }) => rule === "mark-duplicate-key"),
    );

    // WHEN
    const server = after(start, operations);
    const failed = run(server, advance).at(-1);

    // THEN
    expect(marks.map(({ note }) => note?.includes(`${maker}はエラーにならず`))).toEqual([true]);
    expect(failed?.note).toContain(`${maker}で一意のキーが重なったので`);
    expect(failed?.note).toContain("テーブルの行は変わらない");
    expect(failed?.server.rows).toEqual(server.rows);
  });

  it("names the rule on the mark alone when nothing is written to a finished index", () => {
    // GIVEN
    const marked = after(startServer("add unique index"), [...times(6), update("T1", 20, 45)]);

    // WHEN
    const [inserted, undone] = [insert("T2", 50, 5), rollBack("T1")].map((one) => run(marked, one));

    // THEN
    expect(rulesOf(inserted)).toEqual(["", "skip-corrupted-index"]);
    expect(rulesOf(undone).filter((shown) => shown !== "")).toEqual(["skip-corrupted-index", "skip-corrupted-index"]);
    expect(inserted[1].note).toContain("破損の印が付いている");
  });

  it("marks the entry of a deleted row, and takes the entry of a rolled back insertion away", () => {
    // GIVEN
    const finished = after(startServer(), times(6));

    // WHEN
    const [deleted, inserted] = [remove("T1", 10), insert("T1", 50, 55)].map((one) => after(finished, [one]));

    // THEN
    expect(deleted.index?.entries.at(-1)).toEqual({ value: 45, key: 10, isDeleted: true });
    expect(after(deleted, [rollBack("T1")]).index?.entries).toEqual(finished.index?.entries);
    expect(inserted.index?.entries.at(-1)).toEqual({ value: 55, key: 50 });
    expect(after(inserted, [rollBack("T1")]).index?.entries).toEqual(finished.index?.entries);
  });

  it.each<[Statement, string]>([
    ["add index", "一括ロードする"],
    ["change primary key", "一括ロードする"],
    ["add column", "走査した順に一括ロードする"],
  ])("names the step of the DDL that comes next (%s)", (statement, load) => {
    // GIVEN
    const loading = after(startServer(statement), times(statement === "add column" ? 1 : 3));

    // THEN
    expect(operationText(startServer(statement), advance)).toBe("DDL: 準備の段を行う");
    expect(operationText(loading, advance)).toBe(`DDL: ${load}`);
    expect(operationText(loading, { kind: "read table" })).toBe("R がテーブル t を読む");
  });

  it("names both things that the scan of a rebuild with an index does", () => {
    // GIVEN
    const [scanning, loading] = [1, 3].map((count) => after(startServer("add column and unique index"), times(count)));

    // THEN
    expect(operationText(scanning, advance)).toBe("DDL: 走査した順に行を一括ロードし、c のエントリーを集める");
    expect(operationText(loading, advance)).toBe("DDL: 一括ロードする");
  });

  it("says in the scan of a rebuild alone that it collects whole rows", () => {
    // WHEN
    const notes = (["add index", "change primary key"] as const).map((statement) =>
      run(after(startServer(statement), [advance]), advance)
        .map(({ note }) => note)
        .join(),
    );

    // THEN
    expect(notes.map((note) => note.includes("行の全体を集める"))).toEqual([false, true]);
  });
});
