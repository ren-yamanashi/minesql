import { describe, expect, it } from "vite-plus/test";
import { type Server, startServer, type Statement } from "../server";
import { framesOf, lastOf, rulesOf } from "../testing/frames";
import { everyOperation } from "../testing/play";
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
  it("reads the table when the three conditions hold, and returns the error when one does not", () => {
    return everyOperation(({ operation, frames, expected }) => {
      // GIVEN
      if (operation.kind !== "read table") return;

      // THEN
      expect(rulesOf(frames).slice(-2)).toEqual(expected.canRead ? USABLE : UNUSABLE);
    });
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

  it("judges the index by the ID of an insertion that the row log had before the scan ended", () => {
    // GIVEN
    const insert: Operation = { by: "T1", kind: "insert", key: 50, value: 18 };
    const remove: Operation = { by: "T1", kind: "delete", key: 10 };
    const idAfter = (operations: Operation[]) => after(startServer(), operations).index?.trxId;

    // THEN
    expect(idAfter([advance, insert, advance])).toBe(102);
    expect(idAfter([advance, advance, insert])).toBe(101);
    expect(idAfter([advance, remove, advance])).toBe(101);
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

  it("shows the condition on the ID in the scan when it raises the ID, and only then", () => {
    return everyOperation(({ operation, before, now, frames }) => {
      // GIVEN
      if (operation.kind !== "advance" || before.next !== "scan" || now.next !== "sort") return;

      // THEN
      expect(rulesOf(frames).includes("usable-index")).toBe(now.index?.trxId !== before.index?.trxId);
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
