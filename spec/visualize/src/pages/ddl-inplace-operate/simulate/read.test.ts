import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { type Server, startServer, type Statement } from "../server";
import { framesOf, lastOf, rulesOf } from "../testing/frames";
import { everyOperation, moves, play } from "../testing/play";
import { visibilityOf } from "./read";
import { after, canRun, type Operation, run, runAll } from "./run";

const advance: Operation = { kind: "advance" };
const times = (count: number): Operation[] => Array.from({ length: count }, () => advance);
const openView: Operation = { kind: "open view" };
const readTable: Operation = { kind: "read table" };
const endReader: Operation = { kind: "end reader" };

const USABLE = ["usable-index/rows.1", ""];
const UNUSABLE = ["usable-index/rows.2", "unusable-index-error/rows.2"];

describe("visibilityOf", () => {
  it.each<[number, boolean]>([
    [99, true],
    [100, false],
    [101, true],
    [103, false],
    [105, false],
  ])("judges the ID %i by the Read View of the specification's example", (id, expected) => {
    // GIVEN
    const view = { lowLimit: 105, upLimit: 100, open: [100, 103] };

    // THEN
    expect(visibilityOf(view, id).isVisible).toBe(expected);
  });
});

// The tests with random operations can take longer than the default of 5 seconds on a slow machine
describe("read", { timeout: 60_000 }, () => {
  it("reads the table when the four conditions hold, and returns the error when one does not", () => {
    return everyOperation(({ operation, frames, now, expected: { seen } }) => {
      // GIVEN
      if (operation.kind !== "read table") return;

      // THEN
      expect(now.reader?.usability).toMatchObject({ ...seen, isFinished: true, isIntact: true });
      expect(rulesOf(frames).slice(-2)).toEqual(seen?.isVisible && seen.isRowLogIdVisible ? USABLE : UNUSABLE);
    });
  });

  it("cannot use what the DDL made with a Read View from before the commit of the DDL", () => {
    return fc.assert(
      fc.property(moves, (list) => {
        let isEarly = false;
        play(list, ({ operation, frames, before, now }) => {
          // GIVEN
          if (before.reader === undefined && now.reader !== undefined) isEarly = now.next !== "committed";
          if (operation.kind !== "read table" || now.next !== "committed" || !isEarly) return;

          // THEN
          expect(rulesOf(frames).slice(-2)).toEqual(UNUSABLE);
        });
      }),
      { numRuns: 2000 },
    );
  });

  it("opens the Read View with the transactions that are open, that of the DDL among them", () => {
    return everyOperation(({ before, now, expected }) => {
      // GIVEN
      if (before.reader !== undefined || now.reader === undefined) return;
      const { lowLimit, upLimit, open } = now.reader.view;

      // THEN
      const ids = expected.openIds.toSorted((one, other) => one - other);
      expect(open).toEqual(ids);
      expect(lowLimit).toBe(now.nextId);
      expect(upLimit).toBe(ids[0] ?? now.nextId);
    });
  });

  it("keeps the Read View until R ends", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (before.reader === undefined) return;

      // THEN
      expect(now.reader?.view).toEqual(operation.kind === "end reader" ? undefined : before.reader.view);
    });
  });

  it("changes nothing but R by an operation of R", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "open view" && operation.kind !== "read table" && operation.kind !== "end reader") return;

      // THEN
      expect({ ...now, reader: undefined }).toEqual({ ...before, reader: undefined });
    });
  });

  it.each<[string, string[]]>([
    ["DDL のコミットの前に作った Read View で、作ったインデックスを読む", UNUSABLE],
    ["DDL のコミットの後に作った Read View で、作ったインデックスを読む", USABLE],
    ["走査の間の挿入のコミットの後に作った Read View で、作ったインデックスを読む", UNUSABLE],
    ["作り直したテーブルを、古い Read View で読む", UNUSABLE],
  ])("shows the judgement of the example %s", (title, expected) => {
    // WHEN
    const frames = framesOf(title);

    // THEN
    expect(rulesOf(frames).slice(-2)).toEqual(expected);
    expect(lastOf(frames).reader?.usability).toMatchObject({ isFinished: true, isIntact: true });
  });

  it.each<[Statement, number, string]>([
    ["add index", 7, "c のインデックス"],
    ["add column", 5, "主キー"],
    ["add column and unique index", 7, "c のインデックス"],
    ["change primary key", 7, "主キー"],
  ])("takes the index that the DDL (%s) made, whose ID is that of the DDL", (statement, count, index) => {
    // WHEN
    const [now] = [after(startServer(statement), [...times(count), readTable])];

    // THEN
    expect(now.reader?.usability).toMatchObject({ index, trxId: 101, isVisible: true });
  });

  it("reads by the primary key after a DDL that has failed, whatever the Read View is", () => {
    // GIVEN
    const updates = [48, 58, 68, 78].flatMap((value): Operation[] => [
      { by: "T1", kind: "update", key: 10, value },
      { by: "T1", kind: "update", key: 20, value },
    ]);

    for (const [statement, rest] of [
      ["add index", 6],
      ["add column", 2],
    ] as const) {
      const full = [advance, ...updates, { by: "T1", kind: "commit" } as const, openView, ...times(rest)];

      // WHEN
      const now = after(startServer(statement), [...full, readTable]);

      // THEN
      expect(now.next).toBe("rolled back");
      expect(now.reader?.usability).toMatchObject({ index: "主キー", trxId: 80, isVisible: true });
    }
  });

  it("sees the insertion of the row log but not the DDL, and says that MySQL would use the index", () => {
    // WHEN
    const frames = framesOf("走査の間の挿入のコミットの後に作った Read View で、作ったインデックスを読む");

    // THEN
    const { reader, index } = lastOf(frames);
    expect(reader?.usability).toMatchObject({ trxId: 101, rowLogId: 102, isVisible: false, isRowLogIdVisible: true });
    expect(index?.entries).not.toContainEqual({ value: 35, key: 30 });
    expect(frames.at(-2)?.note).toContain("MySQL は、行ログの最大の ID だけで判定する");
  });

  // MySQL judges by the ID of the DDL too when that of the row log is smaller. No operation leads to a smaller one
  it.each<[number, boolean]>([
    [102, true],
    [100, false],
  ])("says that MySQL would use the index when the row log has the ID %i: %s", (rowLogId, expected) => {
    // GIVEN a Read View that sees every ID but that of the DDL
    const committed = after(startServer(), times(7));
    const server: Server = {
      ...committed,
      index: committed.index && { ...committed.index, rowLogId },
      reader: { view: { lowLimit: 103, upLimit: 101, open: [101] } },
    };

    // WHEN
    const frames = run(server, readTable);

    // THEN
    expect(frames.at(-1)?.server.reader?.usability).toMatchObject({ isVisible: false, isRowLogIdVisible: true });
    expect(rulesOf(frames)).toEqual(UNUSABLE);
    expect(frames[0].note?.includes("MySQL は、行ログの最大の ID だけで判定する")).toBe(expected);
  });

  it("keeps on the index the ID of an insertion that the row log had before the scan ended", () => {
    // GIVEN
    const insert: Operation = { by: "T1", kind: "insert", key: 50, value: 18 };
    const remove: Operation = { by: "T1", kind: "delete", key: 10 };
    const indexAfter = (operations: Operation[]) => after(startServer(), operations).index;

    // THEN
    expect(indexAfter([advance, insert, advance])).toMatchObject({ trxId: 101, rowLogId: 102 });
    expect(indexAfter([advance, advance, insert])).toMatchObject({ trxId: 101 });
    expect(indexAfter([advance, advance, insert])?.rowLogId).toBeUndefined();
    expect(indexAfter([advance, remove, advance])?.rowLogId).toBeUndefined();
  });

  it("keeps on the index the largest of the IDs of the insertions that the row log had", () => {
    // GIVEN
    const first: Operation = { by: "T1", kind: "insert", key: 50, value: 18 };
    const second: Operation = { by: "T2", kind: "insert", key: 60, value: 19 };

    // WHEN
    const { index } = after(startServer(), [advance, first, second, advance]);

    // THEN
    expect(index).toMatchObject({ trxId: 101, rowLogId: 103 });
  });

  it.each<[string, Server, Operation]>([
    ["opens a second Read View", after(startServer(), [openView]), openView],
    ["ends without a start", startServer(), endReader],
    ["reads the table before the DDL", startServer(), readTable],
    ["reads the table before the commit of the DDL", after(startServer(), times(6)), readTable],
  ])("does nothing for an operation that %s", (_, server, operation) => {
    // THEN
    expect(canRun(server, operation)).toBe(false);
    expect(run(server, operation)).toEqual([]);
  });

  it("reads again with a new Read View after R has ended", () => {
    // GIVEN
    const old = after(startServer(), [openView, ...times(7)]);

    // WHEN
    const frames = runAll(old, [readTable, endReader, readTable]);

    // THEN
    expect(rulesOf(frames)).toEqual([...UNUSABLE, "", "", ...USABLE]);
  });

  it("shows the condition on the ID in the scan when the index keeps that of the row log, and only then", () => {
    return everyOperation(({ operation, before, now, frames }) => {
      // GIVEN
      if (operation.kind !== "advance" || before.next !== "scan" || now.next !== "sort") return;

      // THEN
      expect(rulesOf(frames).includes("usable-index")).toBe(now.index?.rowLogId !== undefined);
    });
  });

  it("does not end R when R has not started, after the DDL has ended", () => {
    // THEN
    expect(canRun(after(startServer(), times(7)), endReader)).toBe(false);
  });

  it("names the value of the Read View that decides", () => {
    // GIVEN
    const view = { lowLimit: 105, upLimit: 100, open: [100, 103] };

    // THEN
    expect(visibilityOf(view, 99).why).toContain("必ず見える上限 100 より小さい");
    expect(visibilityOf(view, 105).why).toContain("見えない下限 105 以上");
    expect(visibilityOf(view, 103).why).toContain("一覧にある");
    expect(visibilityOf(view, 101).why).toContain("一覧に無い");
  });
});
