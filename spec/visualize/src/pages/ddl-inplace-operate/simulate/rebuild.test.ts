import { describe, expect, it } from "vite-plus/test";
import type { Name } from "../scale";
import { entryText, isRebuild, type NewTable, type Row, type Server, startServer } from "../server";
import { framesOf, lastOf, loggedOf, rulesOf } from "../testing/frames";
import { everyOperation } from "../testing/play";
import { after, canRun, type Operation, run, runAll } from "./run";

const advance: Operation = { kind: "advance" };
const times = (count: number): Operation[] => Array.from({ length: count }, () => advance);
const insert = (by: Name, key: number, value: number): Operation => ({ by, kind: "insert", key, value });
const update = (by: Name, key: number, value: number): Operation => ({ by, kind: "update", key, value });
const updateId = (by: Name, key: number, newKey: number): Operation => ({ by, kind: "update id", key, newKey });
const remove = (by: Name, key: number): Operation => ({ by, kind: "delete", key });
const commit = (by: Name): Operation => ({ by, kind: "commit" });

/** The rows without a delete mark, as id, c and the transaction ID. */
const liveOf = (rows: readonly (Row | NewTable["rows"][number])[]): number[][] =>
  rows.filter((row) => !("isDeleted" in row && row.isDeleted)).map(({ key, value, by }) => [key, value, by]);
const LOG = "row-log-of-rebuild row-log-records";

// The tests with random operations can take longer than the default of 5 seconds on a slow machine
describe("run of a rebuild", { timeout: 60_000 }, () => {
  it("has in the new table the rows of the scan with the applied changes", () => {
    return everyOperation(({ now, expected }) => {
      // WHEN
      const rows = now.newTable && liveOf(now.newTable.rows).toSorted(([one], [other]) => one - other);

      // THEN
      const called = expected.table && [...expected.table].map(([id, { value, by }]) => [id, value, by]);
      expect(rows).toEqual(called?.toSorted(([one], [other]) => one - other));
    });
  });

  it("ends with the rows that the old table had, in the order of the new primary key", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "advance" || now.next !== "committed" || !isRebuild(now.statement)) return;

      // THEN
      const [at, then] = now.statement === "change primary key" ? [1, 0] : [0, 1];
      const order = liveOf(before.rows).toSorted((one, other) => one[at] - other[at] || one[then] - other[then]);
      expect(liveOf(now.rows)).toEqual(order);
      expect(now.rows.some(({ isDeleted }) => isDeleted)).toBe(false);
      expect([now.tableName, now.newTable, now.rowLog]).toEqual(["t", undefined, undefined]);
    });
  });

  it("leaves the old table as it was when it fails", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "advance" || now.next !== "rolled back") return;

      // THEN
      expect([now.tableName, now.rows, now.newTable, now.rowLog]).toEqual(["t", before.rows, undefined, undefined]);
    });
  });

  it("keeps the row log and its error from the preparation until the end", () => {
    return everyOperation(({ now, expected }) => {
      // GIVEN
      if (!expected.isRebuild) return;

      // THEN
      expect(now.rowLog !== undefined).toBe(expected.isLogging);
      expect(now.rowLog?.hasError ?? false).toBe(expected.isLogging && expected.isOver);
      const isIndexMade = now.statement === "add column and unique index" && now.next === "committed";
      expect(now.index !== undefined).toBe(isIndexMade);
    });
  });

  it("fails at the step that looks at a row log with an error, and at no other", () => {
    return everyOperation(({ now, expected }) => {
      // THEN
      expect(now.next === "roll back").toBe(expected.hasFailed && expected.step !== "終わり");
      expect(now.next === "rolled back").toBe(expected.hasFailed && expected.step === "終わり");
      expect(now.next === "committed").toBe(!expected.hasFailed && expected.step === "終わり");
    });
  });

  it("writes the change of a row to the old table before the row log, but for the undo of an insert", () => {
    return everyOperation(({ operation, before, frames }) => {
      // GIVEN
      if (operation.kind === "advance" || before.rowLog === undefined || before.index !== undefined) return;
      if (!["insert", "update", "update id", "delete"].includes(operation.kind) || before.rowLog.hasError) return;

      // THEN
      expect(rulesOf(frames)[0]).toBe("row-log-of-rebuild");
      expect(frames[0].server.rowLog).toEqual(before.rowLog);
      expect(frames[1].path.map(({ step }) => step)).toEqual(["write-row-log"]);
    });
  });

  it("writes a deletion by the old primary key and an insertion of the new row for an update of the primary key", () => {
    return everyOperation(({ operation, before, now, expected }) => {
      // GIVEN
      if (operation.kind !== "update id" || !expected.isRebuild || now.rowLog === undefined || expected.isOver) return;
      const { key, newKey } = operation;
      const old = before.rows.find((row) => row.key === key);
      const by = now.transactions[operation.by]?.id;

      // WHEN
      const [deleted, inserted, ...others] = loggedOf(now).slice(loggedOf(before).length);

      // THEN
      expect(deleted).toMatchObject({ kind: "削除 (作り直し)", id: key, by: old?.by });
      expect(inserted).toEqual({ kind: "挿入 (作り直し)", id: newKey, c: old?.value, by });
      expect(others).toEqual([]);
    });
  });

  describe("examples", () => {
    it("takes the changes of each kind into the new table from the row log", () => {
      // WHEN
      const frames = framesOf("ADD COLUMN の作り直しの間に、挿入、更新、削除する");

      // THEN
      const undone = "prepare-ddl-log write-by-operation/rows.2";
      const renamed = "commit-rebuild rename-names write-by-operation/rows.2";
      expect(rulesOf(frames)).toEqual([
        "inplace-phases transaction-start",
        undone,
        undone,
        "allocate-row-log one-row-log",
        "row-log-of-rebuild",
        `${LOG}/rows.1`,
        "row-log-of-rebuild",
        `${LOG}/rows.2 old-primary-key`,
        "spill-row-log",
        "row-log-of-rebuild",
        `${LOG}/rows.3`,
        "",
        "inplace-phases",
        "keep-scan-order bulk-load-no-redo",
        "flush-before-apply",
        "",
        "apply-row-log/rows.2 apply-by-record/rows.1",
        "apply-row-log/rows.2 apply-by-record/rows.2",
        "apply-row-log/rows.2 apply-by-record/rows.3",
        "apply-row-log/rows.2 keep-row-log",
        "inplace-phases",
        "apply-row-log/rows.2",
        "inplace-ddl-log/rows.2 commit-rebuild write-by-operation/rows.1 keep-row-log",
        renamed,
        renamed,
        "commit-rebuild write-by-operation/rows.1",
        "transaction-sync write-by-operation/rows.1",
        "replay-after-commit replay-order record-contents/rows.2 replay-one-by-one",
        "record-contents/rows.4 replay-one-by-one",
        "record-contents/rows.4 replay-one-by-one",
      ]);
      const [loaded] = frames.filter(({ path }) => path.some(({ step }) => step === "load-in-scan-order"));
      expect(liveOf(loaded.server.newTable?.rows ?? [])).toEqual([
        [10, 45, 90],
        [20, 15, 90],
        [30, 35, 90],
        [40, 25, 90],
      ]);
      expect(liveOf(lastOf(frames).rows).map(([id, c]) => [id, c])).toEqual([
        [10, 45],
        [20, 28],
        [40, 25],
        [50, 18],
      ]);
    });

    it("applies in the commit phase what the DML wrote after the main phase", () => {
      // WHEN
      const frames = framesOf("作り直しの適用を終えた後の変更を、コミットの段で適用する");

      // THEN
      const applied = frames.findIndex(({ path }) => path.some(({ step }) => step === "apply-rest"));
      expect(rulesOf(frames).slice(0, applied + 1)).toEqual([
        "apply-row-log/rows.2 keep-row-log",
        "row-log-of-rebuild",
        `${LOG}/rows.2 old-primary-key`,
        "",
        "inplace-phases",
        "apply-row-log/rows.2 apply-by-record/rows.2",
      ]);
      const valueAt = (at: number) => frames[at].server.newTable?.rows.find(({ key }) => key === 20)?.value;
      expect([valueAt(applied - 1), valueAt(applied)]).toEqual([15, 28]);
    });

    it("writes the changes after the end of the DDL only to the table made anew", () => {
      // WHEN
      const frames = framesOf("ADD COLUMN の作り直しが終わった後に、挿入、更新、削除する");

      // THEN
      const changes = frames.slice(-3);
      expect(changes.map(({ note }) => note)).toEqual(
        changes.map(() => "作り直したテーブルにだけ書く。行ログは、もう無い"),
      );
      for (const { server } of changes)
        expect([server.next, server.newTable, server.rowLog]).toEqual(["committed", undefined, undefined]);
      expect(liveOf(lastOf(frames).rows).map(([id, c]) => [id, c])).toEqual([
        [10, 45],
        [20, 28],
        [40, 25],
        [50, 18],
      ]);
    });

    it("moves the row whose primary key changes, by the old key in the record", () => {
      // WHEN
      const frames = framesOf("主キーを (c, id) に変える間に、c を更新する");

      // THEN
      const [logged] = frames.filter(({ path }) => path.some(({ step }) => step === "write-row-log"));
      const [change] = loggedOf(logged.server);
      expect(change).toMatchObject({ kind: "更新 (作り直し)", id: 20, c: 38, old: { c: 15, by: 90 } });
      expect(rulesOf([logged])).toEqual([`${LOG}/rows.2 old-primary-key`]);
      const orders = frames.map(({ server }) => server.newTable?.rows.map(({ key }) => key).join(" "));
      expect(new Set(orders)).toEqual(new Set([undefined, "", "20 40 30 10", "40 30 20 10"]));
      expect(lastOf(frames).rows.map(({ key }) => key)).toEqual([40, 30, 20, 10]);
    });

    it("moves the row whose id changes, by the records of a deletion and an insertion", () => {
      // WHEN
      const frames = framesOf("ADD COLUMN の作り直しの間に、主キー (id) の値を変える");

      // THEN
      const from = frames.findIndex(({ text }) => text?.includes("削除マークを付ける"));
      expect(rulesOf(frames).slice(from, from + 6)).toEqual([
        "row-log-of-rebuild",
        `${LOG}/rows.3`,
        "row-log-of-rebuild",
        `${LOG}/rows.1`,
        "spill-row-log",
        "",
      ]);
      expect(frames[from].note).toContain("行ログでも、削除と挿入の 2 つの記録に分ける");
      expect(frames[from].server.rows.find(({ key }) => key === 20)?.isDeleted).toBe(true);
      expect(frames[from].server.rows.some(({ key }) => key === 60)).toBe(false);
      expect(frames[from + 2].note).toContain("id 20 の行の c の値 15 を入れる。元のテーブルの B+Tree に書く");
      const keys = frames.map(({ server }) => server.newTable?.rows.map(({ key }) => key).join(" "));
      expect(keys.filter((now, at) => now !== undefined && now !== keys[at - 1])).toEqual([
        "",
        "10 20 30 40",
        "10 30 40",
        "10 30 40 60",
      ]);
      expect(liveOf(lastOf(frames).rows)).toEqual([
        [10, 45, 90],
        [30, 35, 90],
        [40, 25, 90],
        [60, 15, 102],
      ]);
    });

    it("undoes the insertion and then the deletion of an update of the id, with a record for each", () => {
      // WHEN
      const frames = framesOf("作り直しの間に主キー (id) の値を変えた更新を、ロールバックする");

      // THEN
      const [filled] = frames.filter(({ server }) => server.rowLog?.blocks.length === 2);
      expect(loggedOf(filled.server)).toEqual([
        { kind: "削除 (作り直し)", id: 20, by: 90 },
        { kind: "挿入 (作り直し)", id: 60, c: 15, by: 102 },
        { kind: "削除 (作り直し)", id: 60, by: 102 },
        { kind: "挿入 (作り直し)", id: 20, c: 15, by: 90 },
      ]);
      expect(lastOf(frames).next).toBe("committed");
      expect(liveOf(lastOf(frames).rows)).toEqual(liveOf(startServer().rows));
    });

    it("applies each record to the clustered index and then to the index on c", () => {
      // WHEN
      const frames = framesOf("作り直すテーブルの c のインデックスにも、行ログを適用する");

      // THEN
      const from = frames.findIndex(({ path }) => path.some(({ step }) => step === "apply-row-log"));
      const every = "apply-to-every-index";
      expect(rulesOf(frames).slice(from, from + 7)).toEqual([
        "apply-row-log/rows.2 apply-by-record/rows.1",
        every,
        "apply-row-log/rows.2 apply-by-record/rows.2",
        every,
        "apply-row-log/rows.2 apply-by-record/rows.3",
        every,
        "apply-row-log/rows.2 keep-row-log",
      ]);
      const entriesAt = (at: number) => frames[at].server.newTable?.entries?.map((entry) => entryText(entry)).join(" ");
      expect([-1, 0, 1, 2, 3, 4, 5].map((at) => entriesAt(from + at))).toEqual([
        "(15, 20) (25, 40) (35, 30) (45, 10)",
        "(15, 20) (25, 40) (35, 30) (45, 10)",
        "(15, 20) (18, 50) (25, 40) (35, 30) (45, 10)",
        "(15, 20) (18, 50) (25, 40) (35, 30) (45, 10)",
        "(18, 50) (25, 40) (28, 20) (35, 30) (45, 10)",
        "(18, 50) (25, 40) (28, 20) (35, 30) (45, 10)",
        "(18, 50) (25, 40) (28, 20) (45, 10)",
      ]);
      expect([1, 3, 5].map((at) => frames[from + at].note)).toEqual([
        "エントリー (18, 50) を入れる",
        "エントリー (15, 20) を取り除く。エントリー (28, 20) を入れる",
        "エントリー (35, 30) を取り除く",
      ]);
      expect(frames[from + 1].path.map(({ step }) => step)).toEqual(["apply-row-log"]);
      expect(lastOf(frames).index).toEqual({
        state: "完了",
        entries: [
          { value: 18, key: 50 },
          { value: 25, key: 40 },
          { value: 28, key: 20 },
          { value: 45, key: 10 },
        ],
        trxId: 101,
        isCorrupted: false,
        isDirty: false,
      });
    });

    it("fails the rebuild at the first record that gives the index on c a value twice", () => {
      // WHEN
      const frames = framesOf("c の値が途中で重なり、テーブルの作り直しが失敗する");

      // THEN
      const failed = frames.findIndex(({ server }) => server.next === "roll back");
      const [before, now] = [frames[failed - 1], frames[failed]];
      expect(rulesOf([before, now])).toEqual(["apply-row-log/rows.2 apply-by-record/rows.2", "apply-duplicate-key"]);
      expect(now.server.newTable?.entries?.map((entry) => entryText(entry))).toEqual([
        "(25, 40)",
        "(35, 30)",
        "(45, 10)",
      ]);
      expect(now.note).toContain("エントリー (25, 40) が既にあるので、エントリー (25, 20) を入れられない");
      expect(now.server.rowLog).toBeDefined();
      expect(now.server.failedAt).toBe("apply");
      const replayed = frames.slice(failed + 2).map(({ server }) => server);
      expect(replayed.map(({ ddlLog }) => ddlLog.length)).toEqual([3, 2, 1, 0]);
      expect(replayed.map(({ newTable }) => [newTable?.rows.length, newTable?.entries?.length])).toEqual([
        [4, 0],
        [0, 0],
        [0, 0],
        [undefined, undefined],
      ]);
      expect(lastOf(frames).rows.map(({ value }) => value)).toEqual([45, 25, 35, 28]);
    });

    it("writes the opposite records for a rollback", () => {
      // WHEN
      const frames = framesOf("作り直しの間の削除と挿入をロールバックする");

      // THEN
      const [filled] = frames.filter(({ server }) => server.rowLog?.blocks.length === 2);
      expect(loggedOf(filled.server).map(({ kind, id }) => [kind, id])).toEqual([
        ["削除 (作り直し)", 30],
        ["挿入 (作り直し)", 30],
        ["挿入 (作り直し)", 50],
        ["削除 (作り直し)", 50],
      ]);
      expect(liveOf(lastOf(frames).rows)).toEqual(liveOf(startServer().rows));
      // The undo of a delete changes the row first, and the undo of an insert last
      const undone = frames.flatMap(({ text = "" }, at) => (text.includes("変更の前に戻す") ? [at] : []));
      expect(undone.map((at) => loggedOf(frames[at].server).length)).toEqual([1, 4]);
      expect(loggedOf(frames[undone[1] - 1].server)).toHaveLength(4);
      expect(frames[undone[1] - 1].server.rows.find(({ key }) => key === 50)?.isDeleted).toBe(false);
    });

    it("fails during the build when the row log has reached its limit before the scan", () => {
      // WHEN
      const frames = framesOf("作り直しの行ログが、走査の前に上限に達する");

      // THEN
      const reached = frames.findIndex(({ server }) => server.rowLog?.hasError);
      expect(frames[reached].server.rowLog?.blocks).toHaveLength(3);
      expect(rulesOf(frames).slice(reached)).toEqual([
        "row-log-limit row-log-limit-error/rows.2",
        "row-log-of-rebuild",
        "row-log-limit",
        "",
        "inplace-phases",
        "row-log-limit row-log-limit-error/rows.2",
        "write-by-operation/rows.2 keep-row-log",
        "replay-after-commit replay-order record-contents/rows.1 replay-free-tree replay-one-by-one",
        "record-contents/rows.6 replay-one-by-one",
        "record-contents/rows.2 replay-one-by-one",
      ]);
      expect(lastOf(frames).next).toBe("rolled back");
      expect(liveOf(lastOf(frames).rows).map(([id, c]) => [id, c])).toEqual([
        [10, 78],
        [20, 78],
        [40, 25],
      ]);
    });
  });

  const many = [48, 58, 68, 78].flatMap((value) => [update("T1", 10, value), update("T1", 20, value)]);
  const change = [...many, commit("T1")];
  it.each<[string, Server, string]>([
    ["the scan", after(startServer("change primary key"), [advance, ...change]), "build-index.scan"],
    ["the merge", after(startServer("change primary key"), [...times(2), ...change]), "build-index.sort"],
    ["the load", after(startServer("change primary key"), [...times(3), ...change]), "build-index.bulk-load"],
    [
      "the scan that loads the table",
      after(startServer("add column and unique index"), [advance, ...change]),
      "build-index.load-in-scan-order",
    ],
    [
      "the merge for the index of the new table",
      after(startServer("add column and unique index"), [...times(2), ...change]),
      "build-index.sort",
    ],
    [
      "the load of the index of the new table",
      after(startServer("add column and unique index"), [...times(3), ...change]),
      "build-index.bulk-load",
    ],
    ["the application", after(startServer("add column"), [...times(2), ...change]), "inplace.apply-row-log"],
    ["the commit phase", after(startServer("add column"), [...times(4), ...change]), "inplace.apply-rest"],
  ])("fails at %s that comes first after the limit", (_, server, step) => {
    // WHEN
    const frames = runAll(server, times(6));

    // THEN
    const failed = frames.findIndex(({ server: { next } }) => next === "roll back");
    expect(frames[failed].path.map((visit) => `${visit.flow}.${visit.step}`).at(-1)).toBe(step);
    expect(rulesOf(frames)[failed]).toBe("row-log-limit row-log-limit-error/rows.2");
    expect(lastOf(frames).next).toBe("rolled back");
    expect(lastOf(frames).ddlLog).toEqual([]);
  });

  it("names the steps of the flows that each phase of the DDL passes", () => {
    // WHEN
    const phasesOf = (server: Server, count: number) =>
      times(count).map((_, at) =>
        run(after(server, times(at)), advance).flatMap(({ path }) =>
          path.map(({ flow, step, answer }) => `${flow}.${step}${answer === undefined ? "" : `:${answer}`}`),
        ),
      );

    // THEN
    const prepared = [
      "inplace.instruct-prepare",
      "inplace.is-rebuild:yes",
      "inplace.create-new-table",
      "inplace.create-btree",
      "inplace.allocate-row-log",
    ];
    const started = ["inplace.instruct-main", "inplace.build"];
    const flushed = ["build-index.flush-pages", "build-index.is-mark-skipped:no", "build-index.write-load-mark"];
    const committed = [
      "inplace.instruct-commit",
      "inplace.apply-rest",
      "inplace.write-ddl-log",
      "inplace.is-rebuilt:yes",
      "inplace.swap-tables",
      "inplace.swap-tables",
      "inplace.drop-old-table",
    ];
    expect(phasesOf(startServer("add column"), 5)).toEqual([
      prepared,
      [...started, "build-index.is-order-kept:yes", "build-index.load-in-scan-order"],
      flushed,
      [],
      committed,
    ]);
    expect(phasesOf(startServer("add column and unique index"), 7)).toEqual([
      prepared,
      [...started, "build-index.is-order-kept:yes", "build-index.load-in-scan-order"],
      ["build-index.sort"],
      ["build-index.bulk-load"],
      flushed,
      [],
      committed,
    ]);
    expect(phasesOf(startServer("change primary key"), 7)).toEqual([
      prepared,
      [...started, "build-index.is-order-kept:no", "build-index.scan"],
      ["build-index.sort"],
      ["build-index.bulk-load"],
      flushed,
      [],
      committed,
    ]);
  });

  it("writes the records of the DDL log in the order of the changes, and replays them from the newest", () => {
    // WHEN
    const frames = runAll(startServer("add column"), times(5));

    // THEN
    const states = frames.map(({ server }) => server.ddlLog.map(({ id, state }) => `${id} ${state}`));
    expect(states.at(-5)).toEqual([
      ...[1, 2, 3].map((id) => `${id} deleted`),
      "4 inserted",
      ...[5, 6, 7, 8].map((id) => `${id} deleted`),
      "9 inserted",
      "10 inserted",
    ]);
    expect(states.slice(-4)).toEqual([["4 left", "9 left", "10 left"], ["4 left", "9 left"], ["4 left"], []]);
    expect(frames.at(-5)?.server.ddlLog.map(({ kind, target }) => `${kind}: ${target}`)).toEqual([
      "ファイルの削除: #sql-ib1.ibd",
      "内部形式の破棄: #sql-ib1",
      "B+Tree の解放: #sql-ib1 の主キー",
      "動的メタデータの控えの削除: 古いテーブル",
      "ファイルの名前の変更: #sql-ib2.ibd → t.ibd",
      "内部形式の名前の変更: #sql-ib2 → t",
      "ファイルの名前の変更: t.ibd → #sql-ib1.ibd",
      "内部形式の名前の変更: t → #sql-ib1",
      "動的メタデータの控えの削除: 古いテーブル",
      "ファイルの削除: #sql-ib2.ibd",
    ]);
  });

  it("renames the old table before the new one", () => {
    // WHEN
    const frames = runAll(after(startServer("add column"), times(4)), [advance]);

    // THEN
    const names = frames.map(({ server }) => `${server.tableName} ${server.newTable?.name ?? "-"}`);
    expect(names.filter((name, at) => name !== names[at - 1])).toEqual([
      "t #sql-ib1",
      "#sql-ib2 #sql-ib1",
      "#sql-ib2 t",
      "t -",
    ]);
  });

  it("deletes by the old value of (c, id) when the id changes while the definition of the primary key does", () => {
    // GIVEN
    const server = after(startServer("change primary key"), [advance, updateId("T1", 20, 60), commit("T1")]);

    // THEN
    expect(loggedOf(server)[0]).toEqual({ kind: "削除 (作り直し)", id: 20, c: 15, by: 90 });
    expect(after(server, times(7)).rows.map(({ key }) => key)).toEqual([60, 40, 30, 10]);
  });

  it("promises no record for an update of the id once the row log has reached its limit", () => {
    // GIVEN
    const server = after(startServer("add column"), [advance, ...many]);

    // WHEN
    const [marked, ...others] = run(server, updateId("T1", 20, 60));

    // THEN
    expect(marked.note).not.toContain("行ログ");
    expect(rulesOf(others)).toEqual(["row-log-limit", "row-log-of-rebuild", "row-log-limit"]);
  });

  it("writes to the new table alone after it has added the column", () => {
    // GIVEN
    const rebuilt = after(startServer("add column"), times(5));

    // WHEN
    const frames = run(rebuilt, update("T1", 20, 28));

    // THEN
    expect(rulesOf(frames)).toEqual([""]);
    expect(frames[0].note).toContain("作り直したテーブルにだけ書く");
    expect(run(startServer("add column"), update("T1", 20, 28))[0].note).toBeUndefined();
    expect(lastOf(frames).rows.find(({ key }) => key === 20)?.value).toBe(28);
  });

  it("names the row log at a commit only while the DDL keeps one", () => {
    // GIVEN
    const before = after(startServer("add column"), [update("T1", 20, 28)]);
    const during = after(startServer("add column"), [advance, update("T1", 20, 28)]);
    const rebuilt = after(startServer("add column"), [...times(5), update("T1", 20, 28)]);

    // WHEN
    const notes = [before, during, rebuilt].map((server) => run(server, commit("T1"))[0].note);

    // THEN
    expect(notes).toEqual([undefined, "コミットでは、行ログにも、新しいテーブルにも書かない", undefined]);
  });

  it("offers no change of a row after it has changed the primary key", () => {
    // GIVEN
    const rebuilt = after(startServer("change primary key"), times(7));

    // THEN
    expect(rebuilt.next).toBe("committed");
    for (const one of [insert("T1", 50, 18), update("T1", 20, 28), updateId("T1", 20, 60), remove("T1", 30)])
      expect(canRun(rebuilt, one)).toBe(false);
  });

  it("applies in the commit phase a full block and the record after it, and nothing more", () => {
    // GIVEN
    const changes = [update("T1", 10, 48), update("T1", 20, 28), update("T1", 30, 38), commit("T1")];
    const server = after(startServer("add column"), [...times(4), ...changes]);

    // WHEN
    const frames = run(server, advance).filter(({ path }) => path.some(({ step }) => step === "apply-rest"));

    // THEN
    expect([server.rowLog?.blocks.length, server.rowLog?.memory.length]).toEqual([1, 1]);
    expect(frames.map(({ focus }) => focus?.entries?.map(({ key }) => key))).toEqual([[10], [20], [30]]);
  });

  it.each<[string, Operation[]]>([
    ["the block of the file", [update("T1", 20, 25), update("T1", 40, 28), commit("T1")]],
    ["the block of the memory", [update("T1", 20, 25), commit("T1")]],
  ])(
    "fails in the commit phase when %s gives the index on c a value twice, before it swaps the tables",
    (_, changes) => {
      // GIVEN
      const server = after(startServer("add column and unique index"), [...times(6), ...changes]);

      // WHEN
      const frames = run(server, advance);

      // THEN
      expect(server.next).toBe("commit");
      expect(rulesOf(frames)).toEqual([
        "inplace-phases",
        "apply-row-log/rows.2 apply-by-record/rows.2",
        "apply-duplicate-key",
      ]);
      expect(frames.at(-1)?.path.map(({ step }) => step)).toEqual(["apply-rest"]);
      expect(lastOf(frames)).toMatchObject({ next: "roll back", failedAt: "commit", tableName: "t" });
      expect(after(server, times(2)).next).toBe("rolled back");
    },
  );

  it("fails the rebuild at the merge when the collected entries have a value twice, and keeps the row log", () => {
    // GIVEN
    const server = after(startServer("add column and unique index"), [
      update("T1", 20, 25),
      commit("T1"),
      ...times(2),
      update("T2", 10, 48),
      commit("T2"),
    ]);

    // WHEN
    const [failed, ...others] = run(server, advance);

    // THEN
    expect(others).toEqual([]);
    expect(rulesOf([failed])).toEqual(["build-duplicate-key"]);
    expect(failed.path.map(({ step }) => step)).toEqual(["sort"]);
    expect(failed.note).toContain("元のテーブルは変わらない");
    expect(failed.server).toMatchObject({ next: "roll back", failedAt: "sort", rowLog: server.rowLog });
    expect(failed.server.newTable?.entries ?? []).toEqual([]);
    expect(after(failed.server, [advance])).toMatchObject({
      next: "rolled back",
      buildFile: undefined,
      rowLog: undefined,
      rows: server.rows,
    });
  });

  it("says at the limit of the row log that the DDL will fail, or that it has failed already", () => {
    // GIVEN a rebuild that has failed at the merge, and one that has not
    const start = after(startServer("add column and unique index"), [update("T1", 20, 25), commit("T1")]);
    const servers = [2, 3].map((count) => after(start, times(count)));
    const values = [51, 52, 53, 54, 55, 56, 57, 58];

    // WHEN
    const notes = servers.map(
      (server) =>
        runAll(
          server,
          values.map((value) => update("T1", 10, value)),
        ).find(({ server: { rowLog } }) => rowLog?.hasError)?.note,
    );

    // THEN
    expect(servers.map(({ next }) => next)).toEqual(["sort", "roll back"]);
    expect(notes[0]).toContain("次に行うもので失敗する");
    expect(notes[1]).toContain("既に失敗している");
    expect(notes[1]).not.toContain("次に行うもの");
  });

  it("collects the entries of the index on c in the order of the scan, and sorts them in the next step", () => {
    // WHEN
    const [scanned, sorted] = [2, 3].map((count) => after(startServer("add column and unique index"), times(count)));

    // THEN
    expect(scanned.buildFile?.isSorted).toBe(false);
    expect(scanned.buildFile?.entries.map(({ key }) => key)).toEqual([10, 20, 30, 40]);
    expect(sorted.buildFile?.isSorted).toBe(true);
    expect(sorted.buildFile?.entries.map(({ key }) => key)).toEqual([20, 40, 30, 10]);
  });

  it("points at no row when it applies the record of a deletion", () => {
    // GIVEN
    const server = after(startServer("add column"), [...times(4), remove("T1", 30), commit("T1")]);

    // WHEN
    const [applied] = run(server, advance).filter(({ path }) => path.some(({ step }) => step === "apply-rest"));

    // THEN
    expect(applied.focus?.entries).toEqual([]);
  });

  it("loads the sorted rows without the rule on the order of the scan when the primary key changes", () => {
    // WHEN
    const [loaded] = run(after(startServer("change primary key"), times(3)), advance);

    // THEN
    expect(rulesOf([loaded])).toEqual(["bulk-load-no-redo"]);
  });

  it("shows the rule on the row log at the undo of a row too", () => {
    // WHEN
    const frames = run(after(startServer("add column"), [advance, remove("T1", 30)]), { by: "T1", kind: "roll back" });

    // THEN
    expect(rulesOf(frames)).toEqual(["row-log-of-rebuild", `${LOG}/rows.1`, "spill-row-log", ""]);
  });

  it("gets the records of the preparation back at the rollback, and plays them from the newest", () => {
    // GIVEN
    const failed = after(startServer("add column"), [advance, ...change, advance]);

    // WHEN
    const [rolledBack, freed, dropped, deleted] = run(failed, advance);

    // THEN
    expect(rolledBack.server.ddlLog.map(({ state }) => state)).toEqual(["left", "left", "left"]);
    expect([freed, dropped, deleted].map(({ server }) => server.ddlLog.map(({ id }) => id))).toEqual([[1, 2], [1], []]);
    expect(freed.text).toContain("B+Tree を解放する");
    expect(freed.server.newTable).toMatchObject({ rows: [], isDirty: false });
    expect(dropped.text).toContain("内部形式を破棄する");
    expect(deleted.server.newTable).toBeUndefined();
  });

  it("empties the loaded table when the rollback frees its B+Tree", () => {
    // GIVEN
    const failed = after(startServer("add column"), [...times(2), ...change, ...times(2)]);

    // WHEN
    const [rolledBack, freed] = run(failed, advance);

    // THEN
    expect([rolledBack, freed].map(({ server }) => server.newTable?.rows.length)).toEqual([4, 0]);
  });

  it("applies no insertion of what is there already, and no deletion of what is not", () => {
    return everyOperation(({ frames }) => {
      // GIVEN
      const contentsOf = ({ index, newTable }: Server) => newTable?.rows ?? index?.entries ?? [];

      // THEN
      for (const [at, { rules = [], server }] of frames.entries()) {
        const part = rules.find(({ rule }) => rule === "apply-by-record")?.part;
        // The rows before the first step of an operation are those of the operation before it, which has its own turn
        if (part === undefined || at === 0) continue;
        const change = contentsOf(server).length - contentsOf(frames[at - 1].server).length;
        expect([part, change]).toEqual([
          part,
          { "rows.1": 1, "rows.2": 0, "rows.3": -1, "rows.4": 1, "rows.5": -1 }[part],
        ]);
      }
    });
  });

  it("closes the Read View of the DDL by the end", () => {
    return everyOperation(({ now }) => {
      // THEN
      if (now.next === "committed" || now.next === "rolled back") expect(now.view).toBeUndefined();
    });
  });
});
