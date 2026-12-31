import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, rules } from "../model-text";
import { ruleTitle } from "../rule-title";
import { FULL_CELLS, PAGE_CELLS, type RowId, ROWS, SEGMENTS, type SessionId, SESSIONS } from "../scale";
import { isHeader, type Pointer, recordsOf, type Row, type Server, slotOf, startServer, type UndoLog } from "../server";
import { after, canRun, type Operation, run } from "./run";
import type { Frame } from "./trace";

const last = (frames: readonly Frame[]): Server => frames.at(-1)?.server as Server;
const update = (by: SessionId, row: RowId, value: number): Operation => ({ by, kind: "update", row, value });
const updates = (count: number): Operation[] => Array.from({ length: count }, (_, at) => update("T1", 10, 111 + at));
const commit = (by: SessionId): Operation => ({ by, kind: "commit" });
const end = (by: SessionId): Operation => ({ by, kind: "end-statement" });
/** The second transaction of T2 gets the rollback segment of T1, and the two take its three slots. */
const crowded: Operation[] = [
  update("T1", 10, 110),
  update("T2", 20, 210),
  commit("T2"),
  { by: "T2", kind: "insert", row: 40, value: 400 },
  { by: "T1", kind: "insert", row: 50, value: 500 },
];
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ rules: refs = [] }) =>
    refs.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`)),
  );
const pointersTo = (server: Server, { segment, page, at }: Pointer) =>
  server.segments[segment].slots.flatMap((log) => log?.pages ?? []).find(({ number }) => number === page)?.cells[at];
const logsOf = ({ segments }: Server): UndoLog[] =>
  SEGMENTS.flatMap((id) => [...segments[id].slots.flatMap((log) => log ?? []), ...segments[id].waiting]);
const rowsOf = ({ rows }: Server): [RowId, Row][] =>
  ROWS.flatMap((id): [RowId, Row][] => {
    const row = rows[id];
    return row === undefined ? [] : [[id, row]];
  });

const by = fc.constantFrom(...SESSIONS);
const row = fc.constantFrom(...ROWS);
const value = fc.integer({ min: 0, max: 5 });
const anyOperations = fc.array(
  fc.oneof(
    { weight: 6, arbitrary: fc.record({ by, kind: fc.constant("insert" as const), row, value }) },
    { weight: 12, arbitrary: fc.record({ by, kind: fc.constant("update" as const), row, value }) },
    { weight: 4, arbitrary: fc.record({ by, kind: fc.constant("delete" as const), row }) },
    { weight: 4, arbitrary: fc.record({ by, kind: fc.constant("end-statement" as const) }) },
    { weight: 2, arbitrary: fc.record({ by, kind: fc.constant("rollback-statement" as const) }) },
    { weight: 1, arbitrary: fc.record({ by, kind: fc.constant("rollback" as const) }) },
    { weight: 1, arbitrary: fc.record({ by, kind: fc.constant("commit" as const) }) },
  ),
  { maxLength: 80, size: "max" },
);
// From the start alone, hardly any list has an undo log of insertions that is too large to keep
const operations = fc
  .tuple(fc.constantFrom(0, 0, 3, 5), anyOperations)
  .map(([count, list]): Operation[] => [
    ...ROWS.slice(3, 3 + count).map((id): Operation => ({ by: "T1", kind: "insert", row: id, value: 1 })),
    ...list,
  ]);

type Played = {
  before: Server;
  operation: Operation;
  frames: Frame[];
  now: Server;
  /** The rows as the transaction and the statement of the session found them when they first changed each. */
  found: { transaction: Found; statement: Found };
};
type Found = ReadonlyMap<RowId, Row | undefined>;

const find = (found: Found, id: RowId, { rows }: Server): Found =>
  found.has(id) ? found : new Map([...found, [id, rows[id]]]);

function play(list: readonly Operation[]): Played[] {
  const played: Played[] = [];
  const founds: Partial<Record<SessionId, Played["found"]>> = {};
  let server = startServer();
  for (const operation of list) {
    if (!canRun(server, operation)) continue;
    const { by: session } = operation;
    const frames = run(server, operation);
    const now = last(frames);
    let found = founds[session] ?? { transaction: new Map(), statement: new Map() };
    // A change that got an error leaves the row as it was
    if ("row" in operation && now.rows[operation.row] !== server.rows[operation.row]) {
      const { transaction, statement } = found;
      found = {
        transaction: find(transaction, operation.row, server),
        statement: find(statement, operation.row, server),
      };
    }
    played.push({ before: server, operation, frames, now, found });
    founds[session] = operation.kind === "end-statement" ? { ...found, statement: new Map() } : found;
    if (now.sessions[session] === undefined) delete founds[session];
    server = now;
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
/** The rollback segment that the transaction of the session has, or gets when the operation begins one. */
const segmentOf = ({ sessions, segments, nextSegment }: Server, session: SessionId) =>
  segments[sessions[session]?.segment ?? nextSegment];
const SCENES: Record<string, (played: Played) => boolean> = {
  "a rollback segment has no free slot for a new undo log": has("no-free-slot"),
  "a kept undo log of the other kind holds a slot when none is free": (played) =>
    has("no-free-slot")(played) &&
    segmentOf(played.before, played.operation.by).slots.some((log) => log?.state === "kept"),
  "the first change of a transaction finds no free slot": (played) =>
    has("no-free-slot")(played) && played.before.sessions[played.operation.by] === undefined,
  "an undo log gets a second page": has("add-page"),
  "a rollback frees the second page": ({ before, operation, now }) => {
    if (operation.kind !== "rollback-statement") return false;
    const count = (server: Server) => logsOf(server).reduce((sum, { pages }) => sum + pages.length, 0);
    return count(now) < count(before) && logsOf(now).length === logsOf(before).length;
  },
  "a small undo log is kept": has("log-state-at-end/rows.1"),
  "a large undo log of insertions is freed": has("log-state-at-end/rows.2"),
  "a large undo log of updates waits for the purge": has("log-state-at-end/rows.3"),
  "a kept undo log of insertions is used again": has("reuse-insert-log"),
  "a kept undo log of updates is used again": has("reuse-update-log"),
  "a row is inserted over a delete mark": has("log-of-insert-over-delete-marked"),
  "a rollback puts the delete mark back": has("rollback-actions/rows.削除マークつきの行の更新"),
  "a rollback takes a delete mark off": has("rollback-actions/rows.削除マーク"),
  "a rollback removes an inserted row": has("rollback-actions/rows.挿入"),
  "a statement is undone after another one of the transaction": ({ before, operation }) =>
    operation.kind === "rollback-statement" && (before.sessions[operation.by]?.savepoint ?? 0) > 0,
  "a transaction is undone over two statements": ({ before, operation }) => {
    const session = operation.kind === "rollback" ? before.sessions[operation.by] : undefined;
    return session !== undefined && session.savepoint > 0 && session.next > session.savepoint;
  },
  "a transaction with both undo logs ends": ({ before, operation }) =>
    operation.kind === "commit" && Object.keys(before.sessions[operation.by]?.slots ?? {}).length === 2,
  "another transaction is in progress when one ends": ({ before, operation }) =>
    operation.kind === "commit" && Object.values(before.sessions).filter((one) => one !== undefined).length === 2,
  "a history list has undo logs already when one is added": ({ before, now }) =>
    SEGMENTS.some((id) => {
      const [old, added] = [before.segments[id].history.length, now.segments[id].history.length];
      return old > 0 && added > old;
    }),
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

  it("writes what the row was before it changes the row", () => {
    // GIVEN
    const server = startServer();

    // WHEN
    const frames = run(server, update("T1", 10, 110));
    const written = frames.findIndex(({ server: now }) => now.segments[0].slots[0]?.pages[0].cells.length === 2);

    // THEN
    expect(frames[written].server.rows[10]).toEqual(server.rows[10]);
    expect(frames[written].server.segments[0].slots[0]?.pages[0].cells[1]).toEqual({
      no: 0,
      kind: "update",
      row: 10,
      old: server.rows[10],
    });
    expect(last(frames).rows[10]).toEqual({
      value: 110,
      isDeleted: false,
      by: 101,
      pointer: { kind: "update", segment: 0, page: 10, at: 1 },
    });
  });

  it("writes an insertion on a row with a delete mark in the undo log of updates", () => {
    // GIVEN
    const server = after(startServer(), [{ by: "T1", kind: "delete", row: 20 }, commit("T1")]);

    // WHEN
    const now = last(run(server, { by: "T2", kind: "insert", row: 20, value: 220 }));

    // THEN
    const written = now.rows[20] === undefined ? undefined : pointersTo(now, now.rows[20].pointer);
    expect(now.rows[20]).toMatchObject({ value: 220, isDeleted: false, pointer: { kind: "update" } });
    expect(written).toMatchObject({ kind: "update-deleted", row: 20 });
    expect(last(run(now, { by: "T2", kind: "rollback" })).rows[20]).toEqual(server.rows[20]);
  });

  it("puts a record that the first page has no room for in a second page, and frees the page when it is undone", () => {
    // GIVEN
    const server = after(startServer(), [...updates(PAGE_CELLS - 1), end("T1")]);

    // WHEN
    const added = last(run(server, update("T1", 20, 220)));
    const undone = last(run(added, { by: "T1", kind: "rollback-statement" }));

    // THEN
    const counts = [server, added, undone].map(({ segments }) =>
      segments[0].slots[0]?.pages.map(({ cells }) => cells.length),
    );
    expect(counts).toEqual([[8], [8, 1], [8]]);
  });

  it("keeps an undo log under 3/4 of a page alone", () => {
    // GIVEN
    const counts = [FULL_CELLS - 2, FULL_CELLS - 1];

    // WHEN
    const states = counts.map((count) => {
      const { slots, waiting } = after(startServer(), [...updates(count), commit("T1")]).segments[0];
      return [slots[0]?.state, waiting[0]?.state];
    });

    // THEN
    expect(states).toEqual([
      ["kept", undefined],
      [undefined, "to-purge"],
    ]);
  });

  it("frees an undo log of insertions that is too large to keep, and its slot", () => {
    // GIVEN
    const insertions = ([40, 50, 60, 70, 80] as const).map((id): Operation => ({
      by: "T1",
      kind: "insert",
      row: id,
      value: 1,
    }));
    const server = after(startServer(), insertions);

    // WHEN
    const { slots, waiting, history } = after(server, [commit("T1")]).segments[0];

    // THEN
    expect(server.segments[0].slots[0]?.pages.map(({ cells }) => cells.length)).toEqual([FULL_CELLS]);
    expect(slots.filter((log) => log !== undefined)).toEqual([]);
    expect([waiting, history]).toEqual([[], []]);
  });

  it("writes the undo log record of a change before it changes the row", () => {
    return everyOperation((played) => {
      // GIVEN a change that got no error
      const { before, operation, frames, now } = played;
      if (!("row" in operation) || has("no-free-slot")(played)) return;
      const { row: id } = operation;

      // WHEN
      const changedAt = frames.findIndex(({ server }) => server.rows[id] !== before.rows[id]);
      const pointer = now.rows[id]?.pointer as Pointer;
      const written = pointersTo(frames[changedAt - 1].server, pointer);

      // THEN
      expect(written).toMatchObject({ row: id });
      expect(written).toEqual(pointersTo(now, pointer));
    });
  });

  it("writes the insertions in the undo log of insertions, and every other change in that of updates", () => {
    return everyOperation(({ now }) => {
      // GIVEN
      const logs = logsOf(now);

      // WHEN
      const placed = logs.flatMap(({ kind, pages }) =>
        pages.flatMap(({ cells }) =>
          cells.flatMap((cell) => (isHeader(cell) ? [] : [{ log: kind, record: cell.kind }])),
        ),
      );

      // THEN
      expect(placed.filter(({ log, record }) => (log === "insert") !== (record === "insert"))).toEqual([]);
    });
  });

  it("takes the transaction number before it changes the state of the undo log of updates", () => {
    return everyOperation(({ before, operation, frames }) => {
      // GIVEN
      const transaction = before.sessions[operation.by];
      if (operation.kind !== "commit" && operation.kind !== "rollback") return;
      if (transaction === undefined || slotOf(before, transaction, "update") === undefined) return;

      // WHEN
      const numberedAt = frames.findIndex(({ server }) => server.counter > before.counter);
      const endedAt = frames.findIndex(({ server }) => slotOf(server, transaction, "update")?.state !== "active");

      // THEN
      expect(numberedAt).toBeGreaterThanOrEqual(0);
      expect(numberedAt).toBeLessThan(endedAt);
    });
  });

  it("reuses a kept undo log, over the old insertions and after the old updates", () => {
    // GIVEN
    const change = (row: RowId): Operation[] => [{ by: "T1", kind: "insert", row, value: 1 }, update("T1", 10, row)];
    const server = after(startServer(), [...change(40), commit("T1"), update("T2", 30, 1), commit("T2")]);

    // WHEN
    const now = after(server, change(50));

    // THEN
    const cells = now.segments[0].slots.map((log) => log?.pages[0].cells.map((cell) => isHeader(cell)));
    expect(cells).toEqual([[true, false], [true, false, true, false], undefined]);
    expect(rulesOf(run(server, change(50)[0]))).toContain("reuse-insert-log");
    expect(rulesOf(run(server, change(50)[1]))).toContain("reuse-update-log");
  });

  it("returns an error when the rollback segment has no free slot, and goes on once it has a kept undo log", () => {
    // GIVEN the transactions of T1 and T2 with three undo logs in the rollback segment 0
    const server = after(startServer(), crowded);
    const refused = update("T2", 30, 330);

    // WHEN
    const frames = run(server, refused);
    const later = run(after(server, [commit("T1")]), refused);

    // THEN
    expect(server.segments[0].slots.map((log) => log?.state)).toEqual(["active", "active", "active"]);
    expect(frames).toHaveLength(1);
    expect(frames[0].result).toContain("エラーを返した");
    expect(frames[0].note).not.toContain("使ったままになる");
    expect(last(frames)).toEqual(server);
    expect(rulesOf(later)).toContain("reuse-update-log");
    expect(last(later).rows[30]?.value).toBe(330);
  });

  it("begins a transaction whose first change finds no free slot, and ends it without an undo log", () => {
    // GIVEN the rollback segment 0 with a kept undo log of insertions, which the next transaction of T2 gets
    const server = after(startServer(), [...crowded, commit("T2"), update("T2", 20, 220), commit("T2")]);

    // WHEN
    const frames = run(server, update("T2", 30, 330));
    const ended = run(last(frames), commit("T2"));
    const undone = run(last(frames), { by: "T2", kind: "rollback" });

    // THEN
    expect(server.segments[0].slots.map((log) => log?.state)).toEqual(["active", "kept", "active"]);
    expect(rulesOf(frames)).toEqual([
      "switch-steps",
      "assign-segment",
      "allocate-log/otherwise",
      "slots-per-segment",
      "no-free-slot",
    ]);
    expect(frames.at(-1)?.note).toContain("取っておいた挿入 undo ログも、undo スロットを使ったままになる");
    expect(last(frames).sessions.T2).toMatchObject({ segment: 0, next: 0, slots: {}, locked: [] });
    expect(last(frames).rows).toEqual(server.rows);
    expect(rulesOf(ended)).toEqual(["commit-without-write-order/rows.2"]);
    expect(rulesOf(undone)).toEqual(["commit-without-write-order/rows.2", "whole-rollback-end"]);
    for (const end of [ended, undone]) {
      expect(end.flatMap(({ path }) => path)).toEqual([]);
      expect(end.at(-1)?.result).toContain("変えた行は無い");
      expect(last(end).counter).toBe(last(frames).counter);
      expect(last(end).segments).toEqual(server.segments);
      expect(last(end).sessions.T2).toBeUndefined();
    }
  });

  it("names the kept undo log of updates that holds a slot when an insertion finds no free slot", () => {
    // GIVEN the rollback segment 0 with two undo logs of T1 and a kept undo log of updates, which T2 gets
    const server = after(startServer(), [
      update("T1", 10, 110),
      update("T2", 20, 210),
      commit("T2"),
      { by: "T1", kind: "insert", row: 40, value: 400 },
      update("T2", 30, 330),
      commit("T2"),
      update("T2", 20, 220),
      commit("T2"),
    ]);

    // WHEN
    const frames = run(server, { by: "T2", kind: "insert", row: 50, value: 500 });

    // THEN
    expect(server.segments[0].slots.map((log) => [log?.kind, log?.state])).toEqual([
      ["update", "active"],
      ["insert", "active"],
      ["update", "kept"],
    ]);
    expect(frames.at(-1)?.note).toContain("取っておいた挿入 undo ログが無いので");
    expect(frames.at(-1)?.note).toContain("取っておいた更新 undo ログも、undo スロットを使ったままになる");
    expect(last(frames).rows[50]).toBeUndefined();
  });

  it("returns the error exactly when the transaction has no undo log of the kind, and its rollback segment has neither a kept one nor a free slot", () => {
    return everyOperation((played) => {
      // GIVEN
      const { before, operation, frames, now } = played;
      if (!("row" in operation)) return;
      const kind = operation.kind === "insert" && before.rows[operation.row] === undefined ? "insert" : "update";
      const transaction = before.sessions[operation.by];
      const { slots } = segmentOf(before, operation.by);

      // WHEN
      const isRefused = has("no-free-slot")(played);

      // THEN
      const hasLog = transaction?.slots[kind] !== undefined;
      const canGet = slots.some((log) => log === undefined || (log.kind === kind && log.state === "kept"));
      expect(isRefused).toBe(!hasLog && !canGet);
      if (!isRefused) return;
      expect([now.rows, now.segments]).toEqual([before.rows, before.segments]);
      expect(now.sessions[operation.by]).toEqual(
        transaction ?? {
          id: before.counter,
          segment: before.nextSegment,
          next: 0,
          savepoint: 0,
          slots: {},
          locked: [],
        },
      );
      expect(frames.at(-1)?.result).toContain("エラーを返した");
      expect(frames.at(-1)?.path).toEqual([
        { flow: "modify-row", step: "is-first-write", answer: "yes" },
        { flow: "modify-row", step: "allocate" },
        { flow: "create-log", step: "choose-slot" },
      ]);
    });
  });

  it("gives a transaction number to a transaction with updates alone", () => {
    // GIVEN
    const change: Operation = { by: "T1", kind: "insert", row: 40, value: 1 };

    // WHEN
    const counters = [change, update("T1", 10, 1)].map((one) => after(startServer(), [one, commit("T1")]).counter);

    // THEN
    expect(counters).toEqual([102, 103]);
  });

  it("puts the rows back to the start of the statement when it undoes the statement alone", () => {
    return everyOperation(({ operation, now, found, before }) => {
      // GIVEN
      if (operation.kind !== "rollback-statement") return;
      const mine = before.sessions[operation.by]?.locked ?? [];

      // WHEN
      const changed = mine.map((id) => now.rows[id]);

      // THEN
      expect(changed).toEqual(mine.map((id) => (found.statement.has(id) ? found.statement.get(id) : before.rows[id])));
      expect(now.sessions[operation.by]?.next).toBe(before.sessions[operation.by]?.savepoint);
      expect(now.sessions[operation.by]?.locked).toEqual(mine);
    });
  });

  it("puts the rows back to the start of the transaction when it undoes the whole", () => {
    return everyOperation(({ operation, now, found, before }) => {
      // GIVEN
      if (operation.kind !== "rollback") return;
      const mine = before.sessions[operation.by]?.locked ?? [];

      // WHEN
      const changed = mine.map((id) => now.rows[id]);

      // THEN
      expect(mine).toEqual([...found.transaction.keys()]);
      expect(changed).toEqual([...found.transaction.values()]);
      expect(now.sessions[operation.by]).toBeUndefined();
    });
  });

  it("changes no row that another transaction changed", () => {
    return everyOperation(({ before, operation, frames }) => {
      // GIVEN
      const others = SESSIONS.filter((one) => one !== operation.by);

      // WHEN
      const locked = others.flatMap((one) => before.sessions[one]?.locked ?? []);

      // THEN
      for (const { server } of frames) {
        expect(locked.map((id) => server.rows[id])).toEqual(locked.map((id) => before.rows[id]));
        expect(others.map((one) => server.sessions[one])).toEqual(others.map((one) => before.sessions[one]));
      }
    });
  });

  it("changes no row at a commit or at the end of a statement", () => {
    return everyOperation(({ before, operation, now }) => {
      // GIVEN
      if (operation.kind !== "commit" && operation.kind !== "end-statement") return;

      // WHEN
      const rows = rowsOf(now);

      // THEN
      expect(rows).toEqual(rowsOf(before));
    });
  });

  it("numbers the undo log records of a transaction from 0 without a gap over its two undo logs", () => {
    return everyOperation(({ now }) => {
      for (const transaction of Object.values(now.sessions)) {
        // GIVEN
        if (transaction === undefined) continue;

        // WHEN
        const numbers = recordsOf(now, transaction).map(({ record }) => record.no);

        // THEN
        expect(numbers).toEqual(Array.from({ length: transaction.next }, (_, at) => at));
      }
    });
  });

  it("points a row that a transaction in progress changed at the newest undo log record of the row", () => {
    return everyOperation(({ now }) => {
      for (const transaction of Object.values(now.sessions)) {
        // GIVEN
        if (transaction === undefined) continue;
        const changed = rowsOf(now).filter(([, one]) => one.by === transaction.id);

        // WHEN
        const newest = changed.map(([id]) => recordsOf(now, transaction).findLast(({ record }) => record.row === id));

        // THEN
        expect(changed.map(([, { pointer }]) => pointer)).toEqual(newest.map((placed) => placed?.pointer));
        expect(changed.map(([, { pointer }]) => pointersTo(now, pointer))).toEqual(
          newest.map((placed) => placed?.record),
        );
      }
    });
  });

  it("has every ended undo log of updates in the History List of its segment, in the order of the numbers", () => {
    return everyOperation(({ before, operation, now }) => {
      // GIVEN
      const { by: session, kind } = operation;
      const transaction = before.sessions[session];
      const isEnded = kind === "commit" || kind === "rollback";
      const hasUpdates = transaction !== undefined && slotOf(before, transaction, "update") !== undefined;

      // WHEN
      const added = SEGMENTS.flatMap((id) => {
        const count = now.segments[id].history.length - before.segments[id].history.length;
        expect(now.segments[id].history.slice(count)).toEqual(before.segments[id].history);
        return now.segments[id].history.slice(0, count).map(({ by: writer, number }) => ({ id, writer, number }));
      });

      // THEN
      expect(added).toEqual(
        isEnded && hasUpdates ? [{ id: transaction.segment, writer: transaction.id, number: before.counter }] : [],
      );
      for (const { history, slots, waiting } of Object.values(now.segments)) {
        const numbers = history.map(({ number }) => number);
        expect(numbers).toEqual(numbers.toSorted((one, other) => other - one));
        const pages = [...slots, ...waiting].flatMap((log) => (log?.kind === "update" ? log.pages : []));
        for (const { page, at, by: writer, number } of history) {
          expect(pages.find((one) => one.number === page)?.cells[at]).toEqual({ by: writer, number });
        }
      }
    });
  });

  it("leaves an ended undo log in the state that its pages and the used cells call for", () => {
    return everyOperation(({ before, operation, now }) => {
      // GIVEN
      const transaction = before.sessions[operation.by];
      const isRollback = operation.kind === "rollback";
      if ((operation.kind !== "commit" && !isRollback) || transaction === undefined) return;

      for (const kind of ["insert", "update"] as const) {
        const log = slotOf(before, transaction, kind);
        const slot = transaction.slots[kind];
        if (log === undefined || slot === undefined) continue;

        // WHEN
        // A rollback leaves nothing of the transaction after its header, which is always in the first page
        const { cells } = log.pages[0];
        const used = isRollback ? cells.findLastIndex(isHeader) + 1 : cells.length;
        const isSmall = (isRollback || log.pages.length === 1) && used < (PAGE_CELLS * 3) / 4;
        const { slots, waiting } = now.segments[transaction.segment];

        // THEN
        expect(slots[slot]?.state).toBe(isSmall ? "kept" : undefined);
        const isWaiting = waiting.some(({ pages }) => pages[0].number === log.pages[0].number);
        expect(isWaiting).toBe(!isSmall && kind === "update");
      }
    });
  });

  it("has an undo log in progress for each that a transaction has, and no page in two undo logs", () => {
    return everyOperation(({ now }) => {
      // GIVEN
      const logs = logsOf(now);

      // WHEN
      const inProgress = Object.values(now.sessions).reduce(
        (sum, transaction) => sum + Object.values(transaction?.slots ?? {}).length,
        0,
      );

      // THEN
      expect(logs.filter(({ state }) => state === "active")).toHaveLength(inProgress);
      expect(logs.every(({ state }) => state !== "to-free")).toBe(true);
      for (const { slots, waiting } of Object.values(now.segments)) {
        const pages = [...slots, ...waiting].flatMap((log) => log?.pages ?? []);
        expect(new Set(pages.map(({ number }) => number)).size).toBe(pages.length);
        expect(pages.every(({ cells }) => cells.length > 0 && cells.length <= PAGE_CELLS)).toBe(true);
      }
    });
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

  it("shows at each step of the examples the rules that the step follows", () => {
    // GIVEN
    const begin = ["switch-steps assign-segment"];
    const newLog = ["allocate-log/otherwise slots-per-transaction header-created"];
    const write = "log-by-operation/rows.更新と削除マーク record-number own-mini-transaction";
    const change = ["record-system-columns undo-redo-before-data"];
    const kept = "log-state-at-end/rows.1";
    const intoHistory = "to-history-on-commit commit-kept-log history-order";
    const restoring = (kind: string) => `rollback-actions/rows.${kind} restore-value-source`;
    const undone = ["truncate-undone-records free-emptied-page record-number-after-rollback"];
    const expected = {
      行を更新する: [...begin, ...newLog, write, ...change],
      トランザクション全体を戻す: [
        "rollback-order whole-rollback-bound",
        restoring("削除マーク"),
        restoring("既存の行の更新"),
        restoring("既存の行の更新"),
        "rollback-actions/rows.挿入",
        ...undone,
        `${kept} rollback-cleanup`,
        "number-before-state rollback-ends-as-commit",
        kept,
        intoHistory,
        "whole-rollback-end",
      ],
      今のステートメントだけを戻す: [
        "rollback-order statement-rollback",
        restoring("削除マーク"),
        restoring("既存の行の更新"),
        ...undone,
        "statement-rollback-keeps-locks",
      ],
      "小さい undo ログを取っておくコミット": ["record-savepoint", kept, "number-before-state", kept, intoHistory, ""],
      "取っておいた更新 undo ログを使う": [
        ...begin,
        "allocate-log/cases.1 reuse-update-log header-created",
        write,
        ...change,
      ],
      "undo ログレコードが、次のページに続く": [
        "add-page added-page",
        "log-by-operation/rows.更新と削除マーク record-number-increment own-mini-transaction",
        ...change,
      ],
      "大きい undo ログをパージに回すコミット": [
        "record-savepoint",
        "number-before-state",
        "log-state-at-end/rows.3",
        "to-history-on-commit commit-page-count history-order",
        "",
      ],
      削除マークつきの行と同じ主キーを挿入する: [
        ...begin,
        ...newLog,
        `insert-equal-key-delete-marked log-of-insert-over-delete-marked ${write}`,
        ...change,
      ],
      "空きの undo スロットが無いと、エラーを返す": ["allocate-log/otherwise slots-per-segment no-free-slot"],
    };

    // WHEN
    const shown = examples.map(({ title, server, operation }) => [
      title,
      run(server, operation).map((frame) => rulesOf([frame]).join(" ")),
    ]);

    // THEN
    expect(Object.fromEntries(shown)).toEqual(expected);
  });

  it("shows the rules of an insertion, of an undone insertion on a delete mark, and of a freed undo log", () => {
    // GIVEN
    const insertion: Operation = { by: "T1", kind: "insert", row: 40, value: 1 };
    const deleted = after(startServer(), [{ by: "T1", kind: "delete", row: 20 }, commit("T1")]);
    const overDeleted = after(deleted, [{ by: "T2", kind: "insert", row: 20, value: 220 }]);
    const large = after(startServer(), [
      insertion,
      ...([50, 60, 70, 80] as const).map((id): Operation => ({ by: "T1", kind: "insert", row: id, value: 1 })),
    ]);

    // WHEN
    const shown = [
      rulesOf(run(startServer(), insertion)),
      rulesOf(run(overDeleted, { by: "T2", kind: "rollback" })),
      rulesOf(run(large, commit("T1"))),
    ];

    // THEN
    expect(shown[0]).toContain("log-by-operation/rows.挿入");
    expect(shown[1]).toEqual(
      expect.arrayContaining([
        "rollback-actions/rows.削除マークつきの行の更新",
        "restore-value-source",
        "remove-restored-delete-marked",
        "rollback-cleanup",
      ]),
    );
    expect(shown[2]).toEqual(["record-savepoint", "log-state-at-end/rows.2"]);
  });

  it("runs every example", () => {
    // GIVEN
    const list = examples;

    // WHEN
    const counts = list.map(({ server, operation }) => run(server, operation).length);

    // THEN
    expect(counts.every((count) => count > 0)).toBe(true);
    expect(new Set(list.map(({ title }) => title)).size).toBe(list.length);
  });

  it("does nothing for an operation that cannot run", () => {
    // GIVEN
    const server = after(startServer(), [update("T1", 10, 110), end("T1")]);

    // WHEN
    const frames = [
      run(server, update("T2", 10, 120)),
      run(server, update("T1", 10, 110)),
      run(server, { by: "T1", kind: "insert", row: 10, value: 1 }),
      run(server, { by: "T1", kind: "rollback-statement" }),
      run(server, commit("T2")),
      run(after(server, updates(PAGE_CELLS * 2)), update("T1", 20, 1)),
    ];

    // THEN
    expect(frames).toEqual([[], [], [], [], [], []]);
  });
});
