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
const updates = (count: number): Operation[] => Array.from({ length: count }, (_, at) => update("A", 1, 100 + at));
const commit = (by: SessionId): Operation => ({ by, kind: "commit" });
const end = (by: SessionId): Operation => ({ by, kind: "end-statement" });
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
const operations = fc.array(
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
    let found = founds[session] ?? { transaction: new Map(), statement: new Map() };
    if ("row" in operation) {
      const { transaction, statement } = found;
      found = {
        transaction: find(transaction, operation.row, server),
        statement: find(statement, operation.row, server),
      };
    }
    const frames = run(server, operation);
    const now = last(frames);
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

describe("run", () => {
  it("writes what the row was before it changes the row", () => {
    // GIVEN
    const server = startServer();

    // WHEN
    const frames = run(server, update("A", 1, 11));
    const written = frames.findIndex(({ server: now }) => now.segments[0].slots[0]?.pages[0].cells.length === 2);

    // THEN
    expect(frames[written].server.rows[1]).toEqual(server.rows[1]);
    expect(frames[written].server.segments[0].slots[0]?.pages[0].cells[1]).toEqual({
      no: 0,
      kind: "update",
      row: 1,
      old: server.rows[1],
    });
    expect(last(frames).rows[1]).toEqual({
      value: 11,
      isDeleted: false,
      by: 10,
      pointer: { kind: "update", segment: 0, page: 10, at: 1 },
    });
  });

  it("writes an insertion on a row with a delete mark in the undo log of updates", () => {
    // GIVEN
    const server = after(startServer(), [{ by: "A", kind: "delete", row: 2 }, commit("A")]);

    // WHEN
    const now = last(run(server, { by: "B", kind: "insert", row: 2, value: 22 }));

    // THEN
    expect(now.rows[2]).toMatchObject({ value: 22, isDeleted: false, pointer: { kind: "update" } });
    expect(last(run(now, { by: "B", kind: "rollback" })).rows[2]).toEqual(server.rows[2]);
  });

  it("puts a record that the first page has no room for in a second page, and frees the page when it is undone", () => {
    // GIVEN
    const server = after(startServer(), [...updates(PAGE_CELLS - 1), end("A")]);

    // WHEN
    const added = last(run(server, update("A", 2, 22)));
    const undone = last(run(added, { by: "A", kind: "rollback-statement" }));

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
      const { slots, waiting } = after(startServer(), [...updates(count), commit("A")]).segments[0];
      return [slots[0]?.state, waiting[0]?.state];
    });

    // THEN
    expect(states).toEqual([
      ["kept", undefined],
      [undefined, "to-purge"],
    ]);
  });

  it("reuses a kept undo log, over the old insertions and after the old updates", () => {
    // GIVEN
    const change = (row: RowId): Operation[] => [{ by: "A", kind: "insert", row, value: 1 }, update("A", 1, row)];
    const server = after(startServer(), [...change(4), commit("A"), update("B", 3, 1), commit("B")]);

    // WHEN
    const now = after(server, change(5));

    // THEN
    const cells = now.segments[0].slots.map((log) => log?.pages[0].cells.map((cell) => isHeader(cell)));
    expect(cells).toEqual([[true, false], [true, false, true, false], undefined, undefined]);
    expect(rulesOf(run(server, change(5)[0]))).toContain("reuse-insert-log");
    expect(rulesOf(run(server, change(5)[1]))).toContain("reuse-update-log");
  });

  it("gives a transaction number to a transaction with updates alone", () => {
    // GIVEN
    const change: Operation = { by: "A", kind: "insert", row: 4, value: 1 };

    // WHEN
    const counters = [change, update("A", 1, 1)].map((one) => after(startServer(), [one, commit("A")]).counter);

    // THEN
    expect(counters).toEqual([11, 12]);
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
      if (operation.kind !== "commit" || transaction === undefined) return;

      for (const kind of ["insert", "update"] as const) {
        const log = slotOf(before, transaction, kind);
        const slot = transaction.slots[kind];
        if (log === undefined || slot === undefined) continue;

        // WHEN
        const isSmall = log.pages.length === 1 && log.pages[0].cells.length < (PAGE_CELLS * 3) / 4;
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
    const server = after(startServer(), [update("A", 1, 11), end("A")]);

    // WHEN
    const frames = [
      run(server, update("B", 1, 12)),
      run(server, update("A", 1, 11)),
      run(server, { by: "A", kind: "insert", row: 1, value: 1 }),
      run(server, { by: "A", kind: "rollback-statement" }),
      run(server, commit("B")),
      run(after(server, updates(PAGE_CELLS * 2)), update("A", 2, 1)),
    ];

    // THEN
    expect(frames).toEqual([[], [], [], [], [], []]);
  });
});
