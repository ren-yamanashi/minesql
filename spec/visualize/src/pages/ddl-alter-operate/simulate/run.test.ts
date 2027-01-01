import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { flows, rules } from "../../ddl-log-operate/model-text";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { titleOf } from "../rule-title";
import { COLUMN_LIMIT, MAX_ROWS, ROW_LIMIT, VERSION_LIMIT } from "../scale";
import {
  currentColumns,
  emptyServer,
  idOf,
  maxRecord,
  type Row,
  type Server,
  serverOf,
  startServer,
  type Table,
  tableOf,
  type Value,
  valueOf,
} from "../server";
import type { Change } from "../statement";
import { everyOperation, moves, play } from "../testing/play";
import { after, canRun, type Operation, operationText, run, runAll } from "./run";
import type { Frame } from "./trace";

/** The rules of each step, in the order in which the step shows them. */
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.map(({ rules: shown = [] }) =>
    shown.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`)).join(" "),
  );
const lastOf = (frames: readonly Frame[]): Server => frames.at(-1)?.server ?? startServer();

/** The values that a reader gets, by the names of the columns. */
const readAs = (table: Table, row: Row) =>
  Object.fromEntries(currentColumns(table).map((column) => [column.name, valueOf(row, column).value]));
const valuesIn = ({ table }: Server) => table.rows.map((row) => readAs(table, row));

/** Whether the record is from before the column that the update changes. */
function isMissing({ table }: Server, { id, column }: Extract<Operation, { kind: "update" }>): boolean {
  const version = table.rows.find((row) => idOf(table, row) === id)?.version ?? 0;
  return currentColumns(table).some(({ name, addedAt = 0 }) => name === column && addedAt > version);
}

/** Whether the table has a column that the record is from before. */
const hasNewColumn = (server: Server, id: number): boolean =>
  currentColumns(server.table).some(({ name }) => isMissing(server, { kind: "update", id, column: name, value: 0 }));

const alter = (...changes: Change[]): Operation => ({ kind: "alter", changes });
const addColumn: Change = { kind: "add column", column: "b", type: { kind: "INT" } };
const dropColumn: Change = { kind: "drop column", column: "c" };

const SCENES = [
  ...[1, 2, 3, 4, 5, 6, 8, 10, 11].map((row) => `alter-method/rows.${row}`),
  ...[1, 2, 3].map((row) => `varchar-length/rows.${row}`),
  ...[1, 2, 3, 4, 5].map((one) => `instant-fallback/cases.${one}`),
  ...[1, 2, 3].map((row) => `method-by-algorithm/rows.${row}`),
  ...["cases.1", "cases.2", "otherwise"].map((part) => `whole-statement-method/${part}`),
  "instant-fallback/otherwise",
  "instant-error",
  "visible-column-limit",
  "rename-referenced-column",
  "drop-primary-key/rows.1",
  "add-primary-key",
  "update-old-record/cases.1",
  "update-old-record/otherwise",
  "a value of another size in an old record",
  ...["cases.1", "otherwise"].map((part) => `update-old-record/${part} in a record that only dropped columns make old`),
  "copy-foreign-key-column",
  "read-old-record",
  "inplace-ddl-log/rows.1",
  "create-rollback",
  "a row that is too large",
  "a default that a rebuild writes",
  "a default that COPY writes",
];

// The tests with random operations can take longer than the default of 5 seconds on a slow machine
describe("run", { timeout: 60_000 }, () => {
  it("reaches every scene in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const lists = await fc.sample(moves, { numRuns: 1000, seed: 1 });

    // WHEN
    const passed = new Set<string>();
    for (const list of lists) {
      play(list, ({ operation, before, frames, now, expected }) => {
        if (operation.kind === "update" && expected.decisive === "update-old-record/otherwise")
          if (!isMissing(before, operation)) passed.add("a value of another size in an old record");
        if (operation.kind === "update" && expected.decisive !== undefined && !hasNewColumn(before, operation.id))
          passed.add(`${expected.decisive} in a record that only dropped columns make old`);
        for (const shown of rulesOf(frames)) {
          for (const rule of shown.split(" ")) passed.add(rule);
          if (shown.includes("bulk-load-no-redo read-old-record")) passed.add("a default that a rebuild writes");
          if (shown.includes("copy-insert read-old-record")) passed.add("a default that COPY writes");
        }
        if (now.statement?.error === "行が大きすぎる") passed.add("a row that is too large");
      });
    }

    // THEN
    expect(SCENES.filter((scene) => !passed.has(scene))).toEqual([]);
  });

  it("takes the method that the rules call for", () => {
    return everyOperation(({ operation, now, expected }) => {
      // GIVEN
      if (operation.kind !== "alter") return;

      // THEN
      const { method, error } = now.statement ?? {};
      expect(error === undefined ? method : "error").toBe(expected.outcome);
    });
  });

  it("has the values and the row versions that the changes and the updates call for", () => {
    return everyOperation(({ now: { table }, expected }) => {
      // WHEN
      const rows = table.rows.map((row) => [idOf(table, row), row.version, readAs(table, row)]);

      // THEN
      const known = [...expected.rows].map(([id, { version, values }]) => [id, version, Object.fromEntries(values)]);
      const byId = (one: unknown[], other: unknown[]) => Number(one[0]) - Number(other[0]);
      expect(rows.toSorted(byId)).toEqual(known.toSorted(byId));
      expect(table.rowVersion).toBe(expected.version);
      expect(table.columns.length - currentColumns(table).length).toBe(expected.dropped);
      expect(currentColumns(table).map(({ name, type }) => [name, type])).toEqual(
        [...expected.columns].map(([name, { type }]) => [name, type]),
      );
    });
  });

  it("has the keys that the changes call for", () => {
    return everyOperation(({ now: { table }, expected }) => {
      // WHEN
      const columnsOf = (keys: Table["indexes"]) => keys.map(({ name, column }) => [name, column]);

      // THEN
      expect(columnsOf(table.indexes)).toEqual([...expected.indexes]);
      expect(columnsOf(table.foreignKeys)).toEqual([...expected.foreignKeys]);
      expect(table.primaryKey).toEqual(expected.primaryKey);
    });
  });

  it("keeps the values of the columns that INSTANT dropped in place, and leaves them out of a record written anew", () => {
    return everyOperation(({ operation, before, now, expected }) => {
      // GIVEN
      if (operation.kind !== "update" || expected.decisive === undefined) return;

      // WHEN
      const dropped = before.table.columns.filter(({ droppedAt }) => droppedAt !== undefined);
      const valuesOf = ({ table }: Server) => {
        const row = table.rows.find((one) => idOf(table, one) === operation.id);
        return dropped.map(({ position }) => row?.values[position - 1]);
      };

      // THEN
      const isInPlace = expected.decisive === "update-old-record/cases.1";
      expect(valuesOf(now)).toEqual(isInPlace ? valuesOf(before) : dropped.map(() => undefined));
    });
  });

  it("shows the case of an update that applies, and only where the record is older than the table", () => {
    return everyOperation(({ operation, before, frames, expected }) => {
      // GIVEN
      if (operation.kind !== "update") return;

      // THEN
      expect(rulesOf(frames)).toEqual([expected.decisive ?? ""]);
      expect(frames[0].note?.includes("の値がレコードに無い")).toBe(isMissing(before, operation));
    });
  });

  it("shows the first case of the rules on ADD COLUMN and DROP COLUMN that applies, and the check of COPY", () => {
    return everyOperation(({ operation, frames, expected }) => {
      // GIVEN
      if (operation.kind !== "alter") return;

      // WHEN
      const shown = rulesOf(frames).filter((one) => /^(instant-fallback|instant-error|copy-foreign-key)/.test(one));

      // THEN
      expect(shown).toEqual(expected.decisive === undefined ? [] : [expected.decisive]);
    });
  });

  const adds = (...names: string[]): Change[] =>
    names.map((column) => ({ kind: "add column", column, type: { kind: "INT" } }));
  const drops = (...names: string[]): Change[] => names.map((column) => ({ kind: "drop column", column }));
  // A record holds one column of 1500 characters, but not two
  const addLong = (column: string): Change => ({
    kind: "add column",
    column,
    type: { kind: "VARCHAR", length: 1500 },
  });
  it.each<[string, Server, Change[][], Change[], string]>([
    [
      "an empty table and too many columns",
      emptyServer(),
      [adds("b", "d"), drops("b", "d")],
      adds("e", "f"),
      "cases.2",
    ],
    [
      "an empty table and the last row version",
      emptyServer(),
      [adds("b"), drops("b"), adds("d")],
      adds("e"),
      "cases.2",
    ],
    [
      "too many columns and the last row version",
      startServer(),
      [adds("b", "d"), drops("b", "d"), adds("e")],
      adds("f"),
      "cases.3",
    ],
    ["an empty table and a record that is too large", serverOf(tableOf(1500, [])), [], [addLong("b")], "cases.2"],
    [
      "too many columns and a record that is too large",
      serverOf(tableOf(1500)),
      [adds("b", "d"), drops("b", "d")],
      [addLong("e"), ...adds("f")],
      "cases.3",
    ],
    [
      "the last row version and a record that is too large",
      serverOf(tableOf(1500)),
      [adds("b"), drops("b"), adds("d")],
      [addLong("e")],
      "cases.4",
    ],
  ])("names the first of two cases that keep ADD COLUMN from INSTANT: %s", (_, first, lists, last, expected) => {
    // GIVEN
    const server = after(
      first,
      lists.map((changes) => ({ kind: "alter", changes, algorithm: "INSTANT" })),
    );

    // WHEN
    const shown = rulesOf(run(server, alter(...last)));

    // THEN
    expect(shown.filter((one) => one.startsWith("instant-fallback"))).toEqual([`instant-fallback/${expected}`]);
  });

  it.each<[string, Server, Change]>([
    [
      "a column of a foreign key",
      after(startServer(), [alter({ kind: "add foreign key", name: "f1", column: "a" })]),
      { kind: "rename column", column: "a", to: "b" },
    ],
    [
      "a column that another table refers to",
      serverOf({ ...tableOf(10), referenced: "id" }),
      { kind: "rename column", column: "id", to: "b" },
    ],
  ])("fails by COPY for a RENAME COLUMN of %s, and not by INPLACE", (_, server, change) => {
    // GIVEN
    const other: Change = { kind: "modify column", column: "c", type: { kind: "VARCHAR", length: 64 } };

    // WHEN
    const failed = [
      run(server, { kind: "alter", changes: [change], algorithm: "COPY" }),
      run(server, alter(other, change)),
    ];
    const passed = run(server, { kind: "alter", changes: [change], algorithm: "INPLACE" });

    // THEN
    for (const frames of failed) {
      expect(rulesOf(frames).at(-1)).toBe("copy-foreign-key-column");
      expect(lastOf(frames).table).toBe(server.table);
      expect(lastOf(frames).statement?.error).toBeDefined();
    }
    expect(failed.map((frames) => lastOf(frames).statement?.wrong)).toEqual([0, 1]);
    expect(lastOf(passed).statement?.error).toBeUndefined();
  });

  it("names the row by the column of the primary key after its name has changed", () => {
    // GIVEN
    const renamed = after(startServer(), [alter({ kind: "rename column", column: "id", to: "b" })]);
    const update: Operation = { kind: "update", id: 10, column: "a", value: 2 };

    // WHEN
    const texts = [update, { kind: "insert", values: [40, 1, "x"] } as const, { kind: "read" } as const].map(
      (operation) => run(renamed, operation)[0].text,
    );
    const copied = run(renamed, { kind: "alter", changes: [dropColumn], algorithm: "COPY" }).map(({ text }) => text);

    // THEN
    expect(operationText(renamed, update)).toBe("UPDATE t SET a = 2 WHERE b = 10 を実行する");
    expect(texts).toEqual([
      "b が 10 のレコードの a を 2 に更新する",
      "b が 40 のレコードを挿入する",
      "b が 10 のレコードを読む",
    ]);
    expect(copied).toContain("b が 10 の行を、中間テーブルに挿入する");
  });

  it.each<[Operation, string]>([
    [{ kind: "alter", changes: [dropColumn], algorithm: "COPY" }, "ALTER TABLE t DROP COLUMN c, ALGORITHM=COPY"],
    [{ kind: "insert", values: [40, 1, "x"] }, "INSERT INTO t VALUES (40, 1, 'x')"],
    [{ kind: "read" }, "SELECT * FROM t"],
  ])("names the operation %o by its statement", (operation, expected) => {
    // WHEN
    const text = operationText(startServer(), operation);

    // THEN
    expect(text).toBe(`${expected} を実行する`);
  });

  it("leaves the records alone unless it makes the table anew", () => {
    return everyOperation(({ operation, before, now, expected }) => {
      // GIVEN
      if (operation.kind !== "alter" || expected.outcome === "rebuild" || expected.outcome === "copy") return;

      // THEN
      expect(now.table.rows).toBe(before.table.rows);
      if (expected.outcome === "error") expect(now.table).toEqual(before.table);
    });
  });

  it("makes a table with nothing left of the changes by INSTANT, and the key first in its records", () => {
    return everyOperation(({ operation, now: { table }, expected }) => {
      // GIVEN
      if (operation.kind !== "alter" || (expected.outcome !== "rebuild" && expected.outcome !== "copy")) return;

      // WHEN
      const records = table.columns.toSorted((one, other) => one.position - other.position);

      // THEN
      expect(table.name).toBe("t");
      expect(records.map(({ position }) => position)).toEqual(records.map((_, at) => at + 1));
      expect(records.slice(0, table.primaryKey.length).map(({ name }) => name)).toEqual(table.primaryKey);
      for (const column of records) expect(Object.keys(column).toSorted()).toEqual(["name", "position", "type"]);
      for (const { values } of table.rows) expect(values).toHaveLength(records.length);
    });
  });

  it("keeps the rows in the order of the primary key", () => {
    return everyOperation(({ now: { table } }) => {
      // WHEN
      const keys = table.rows.map((row) => table.primaryKey.map((name) => Number(readAs(table, row)[name])));

      // THEN
      for (const [at, key] of keys.slice(1).entries()) {
        const order = key.map((value, place) => value - keys[at][place]).find((one) => one !== 0);
        expect(order).toBeGreaterThan(0);
      }
    });
  });

  it("does not touch the table before the swap", () => {
    return everyOperation(({ operation, before, frames, expected }) => {
      // GIVEN
      if (operation.kind !== "alter" || (expected.outcome !== "rebuild" && expected.outcome !== "copy")) return;

      // WHEN
      const swapped = frames.findIndex(({ server }) => server.old !== undefined);

      // THEN
      expect(swapped).toBeGreaterThan(0);
      for (const { server } of frames.slice(0, swapped)) expect(server.table).toBe(before.table);
      expect(frames[swapped].server.old).toEqual({ ...before.table, name: "#sql2" });
    });
  });

  it("inserts the rows of COPY one at a time, with the mark on the intermediate table", () => {
    return everyOperation(({ operation, before, frames, expected }) => {
      // GIVEN
      if (operation.kind !== "alter" || expected.outcome !== "copy") return;

      // WHEN
      const inserting = frames.filter(({ rules: shown }) => shown?.some(({ rule }) => rule === "copy-insert"));

      // THEN
      expect(inserting.map(({ server }) => server.other?.rows.length)).toEqual(
        before.table.rows.map((_, at) => at + 1),
      );
      expect(inserting.every(({ server }) => server.isMarked)).toBe(true);
      const cleared = frames.find(({ rules: shown }) => shown?.some(({ rule }) => rule === "clear-copy-mark"));
      expect(cleared?.server.isMarked).toBe(false);
    });
  });

  it("reads the kept default for COPY only where a record is older than a column", () => {
    // GIVEN
    const added = after(startServer(), [alter(addColumn)]);

    // WHEN
    const frames = run(added, { kind: "alter", changes: [dropColumn], algorithm: "COPY" });

    // THEN
    expect(rulesOf(frames).filter((shown) => shown.startsWith("copy-insert"))).toEqual([
      "copy-insert read-old-record",
      "copy-insert read-old-record",
      "copy-insert read-old-record",
    ]);
  });

  it.each(["COPY", "INPLACE"] as const)(
    "uses no kept default for a column that the statement drops by %s",
    (algorithm) => {
      // GIVEN
      const added = after(startServer(), [alter(addColumn)]);

      // WHEN
      const changes: Change[] = [
        { kind: "drop column", column: "b" },
        { ...addColumn, column: "d" },
      ];
      const frames = run(added, { kind: "alter", changes, algorithm });

      // THEN
      expect(rulesOf(frames).filter((shown) => shown.includes("read-old-record"))).toEqual([]);
      expect(frames.filter(({ note }) => note?.includes("控えた既定値"))).toEqual([]);
    },
  );

  it("checks the rows for a foreign key that comes with another change", () => {
    // WHEN
    const frames = run(startServer(), alter(addColumn, { kind: "add foreign key", name: "f1", column: "a" }));

    // THEN
    expect(rulesOf(frames).filter((shown) => shown === "copy-insert alter-method/rows.10")).toHaveLength(3);
  });

  it("keeps the foreign key that a table has when another one is added", () => {
    // GIVEN
    const operations = [
      alter(addColumn),
      alter({ kind: "add index", name: "i2", column: "b" }),
      alter({ kind: "add foreign key", name: "f1", column: "a" }),
      alter({ kind: "add foreign key", name: "f2", column: "b" }),
    ];

    // WHEN
    const { table } = after(emptyServer(), operations);

    // THEN
    expect(table.foreignKeys).toEqual([
      { name: "f1", column: "a" },
      { name: "f2", column: "b" },
    ]);
  });

  it("shows a result after several operations only at the last step", () => {
    // WHEN
    const frames = runAll(startServer(), [alter(addColumn), { kind: "read" }]);

    // THEN
    expect(frames.flatMap(({ result }, at) => (result === undefined ? [] : [at]))).toEqual([frames.length - 1]);
  });

  it("records in the DDL log each index that a statement drops", () => {
    // GIVEN
    const indexed = after(startServer(), [alter({ kind: "add index", name: "i2", column: "c" })]);

    // WHEN
    const frames = run(
      indexed,
      alter({ kind: "drop index", name: "i1", column: "a" }, { kind: "drop index", name: "i2", column: "c" }),
    );

    // THEN
    const logs = frames.map(({ server }) => server.log);
    expect(logs).toContainEqual(["i1 の B+Tree の解放", "i2 の B+Tree の解放"]);
  });

  it("names INPLACE as the reason only for a RENAME COLUMN with ALGORITHM=INPLACE", () => {
    // GIVEN
    const changes: Change[] = [{ kind: "rename column", column: "c", to: "b" }];

    // WHEN
    const judged = ([undefined, "INSTANT", "INPLACE"] as const).map(
      (algorithm) => rulesOf(run(startServer(), { kind: "alter", changes, algorithm }))[1],
    );

    // THEN
    expect(judged).toEqual(["", "", "method-by-algorithm/rows.2"]);
  });

  it("keeps the old table until the DDL log is replayed after the commit", () => {
    return everyOperation(({ frames }) => {
      // WHEN
      const committed = frames.findIndex(({ rules: shown }) => shown?.some(({ rule }) => rule === "transaction-sync"));
      const swapped = frames.findIndex(({ server }) => server.old !== undefined);

      // THEN
      if (swapped === -1) return;
      expect(frames.slice(swapped, committed + 1).every(({ server }) => server.old !== undefined)).toBe(true);
      const isRebuild = frames[committed].server.statement?.method === "rebuild";
      const old = isRebuild ? "古いテーブル" : "元のテーブル";
      expect(frames[committed].server.log).toEqual([
        ...(isRebuild ? ["古いテーブルの動的メタデータの控えの削除"] : []),
        `${old} (#sql2) の動的メタデータの控えの削除`,
        `${old} (#sql2) のファイルの削除`,
      ]);
    });
  });

  it("leaves nothing of the statement but the table", () => {
    return everyOperation(({ now: { other, old, isMarked, collected, log } }) => {
      // THEN
      expect([other, old, isMarked, collected].filter((one) => one !== undefined)).toEqual([]);
      expect(log).toEqual([]);
    });
  });

  it("keeps within the limits", () => {
    return everyOperation(({ now: { table } }) => {
      // THEN
      expect(table.rowVersion).toBeLessThanOrEqual(VERSION_LIMIT);
      expect(table.columns.length).toBeLessThanOrEqual(COLUMN_LIMIT);
      expect(maxRecord(table)).toBeLessThanOrEqual(ROW_LIMIT);
      expect(table.rows.length).toBeLessThanOrEqual(MAX_ROWS);
    });
  });

  it("reads the rows of the table without a change to it", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "read") return;

      // WHEN
      const read = now.read?.map((values) => values.map(({ value }) => value));

      // THEN
      expect(now.table).toBe(before.table);
      expect(read).toEqual(valuesIn(before).map((row) => Object.values(row)));
    });
  });

  it("shows only what the model has, and the result at the last step alone", () => {
    return everyOperation(({ frames }) => {
      // WHEN
      const shown = frames.flatMap(({ rules: own = [] }) => own);

      // THEN
      expect(missingEdgesIn(flows, frames)).toEqual([]);
      expect(shown.filter((ref) => !isInRules(rules, ref))).toEqual([]);
      expect(shown.map(({ rule }) => titleOf(rule))).not.toContain("");
      expect(frames.map(({ result }) => result !== undefined)).toEqual(frames.map((_, at) => at === frames.length - 1));
      // A step shows the figure of a rule once
      for (const { rules: own = [] } of frames) expect(new Set(own.map(({ rule }) => rule)).size).toBe(own.length);
    });
  });

  it.each<[string, Server, Operation]>([
    ["has no change", startServer(), alter()],
    ["drops a column that is not there", startServer(), alter({ kind: "drop column", column: "z" })],
    ["drops a column of an index", startServer(), alter({ kind: "drop column", column: "a" })],
    ["changes a column twice", startServer(), alter(dropColumn, { kind: "rename column", column: "c", to: "b" })],
    ["drops the primary key twice", startServer(), alter({ kind: "drop primary key" }, { kind: "drop primary key" })],
    ["inserts an id that is there", startServer(), { kind: "insert", values: [10, 1, "x"] }],
    ["inserts too few values", startServer(), { kind: "insert", values: [40, 1] }],
    ["inserts a value of another type", startServer(), { kind: "insert", values: [40, "x", "x"] }],
    ["updates a row that is not there", startServer(), { kind: "update", id: 40, column: "a", value: 1 }],
    ["updates the primary key", startServer(), { kind: "update", id: 10, column: "id", value: 1 }],
    ["updates a value to the same", startServer(), { kind: "update", id: 10, column: "a", value: 1 }],
    [
      "gives a foreign key a value without a parent",
      after(startServer(), [alter({ kind: "add foreign key", name: "f1", column: "a" })]),
      { kind: "update", id: 10, column: "a", value: 9 },
    ],
  ])("does nothing for an operation that %s", (_, server, operation) => {
    // WHEN
    const frames = run(server, operation);

    // THEN
    expect(canRun(server, operation)).toBe(false);
    expect(frames).toEqual([]);
  });

  describe("the largest record at the limit of 8125 bytes", () => {
    const text = (length: number): Change => ({ kind: "add column", column: "b", type: { kind: "VARCHAR", length } });

    // Outside the VARCHAR columns, a record takes 18 bytes and two INT of 4
    it.each<[string, number, Change, string | undefined]>([
      ["is 8125 bytes", 2014, text(10), undefined],
      ["is 8126 bytes", 524, text(1500), "行が大きすぎる"],
    ])("makes the table anew unless the record goes past it: %s", (_, length, change, expected) => {
      // GIVEN
      const server = serverOf(tableOf(length));

      // WHEN
      const errors = (["INPLACE", "COPY"] as const).map(
        (algorithm) => after(server, [{ kind: "alter", changes: [change], algorithm }]).statement?.error,
      );

      // THEN
      expect(errors).toEqual([expected, expected]);
    });

    // The records of a table that INSTANT has changed take one more byte, for the row version
    it.each<[string, number, Change, string]>([
      ["is 8125 bytes", 2023, addColumn, "instant"],
      ["is 8126 bytes", 2014, text(10), "rebuild"],
    ])("adds a column by INSTANT unless the record can go past it: %s", (_, length, change, expected) => {
      // GIVEN
      const server = serverOf({ ...tableOf(length), rowVersion: 1 });

      // WHEN
      const { statement } = after(server, [alter(change)]);

      // THEN
      expect(statement?.method).toBe(expected);
    });
  });

  it.each<[string, Value, boolean]>([
    ["a", 0, true],
    ["a", 99, true],
    ["a", -1, false],
    ["a", 100, false],
    ["a", 1.5, false],
    ["a", "2", false],
    ["c", "zz", true],
    ["c", "other", false],
    ["c", 1, false],
  ])("takes for the column %s the value %o: %s", (column, value, expected) => {
    // GIVEN
    const values = column === "a" ? [40, value, "x"] : [40, 1, value];

    // WHEN
    const canInsert = canRun(startServer(), { kind: "insert", values });
    const canUpdate = canRun(startServer(), { kind: "update", id: 10, column, value });

    // THEN
    expect([canInsert, canUpdate]).toEqual([expected, expected]);
  });

  it("does not insert more than the 6 rows that the page holds", () => {
    // GIVEN
    const ids = [1, 2, 3, 4, 5, 6, 7];

    // WHEN
    const server = after(
      emptyServer(),
      ids.map((id) => ({ kind: "insert", values: [id, 1, "x"] })),
    );

    // THEN
    expect(server.table.rows).toHaveLength(6);
  });

  it("adds and drops columns by INSTANT with one step of the row version", () => {
    // WHEN
    const { table } = after(startServer(), [alter(addColumn, dropColumn)]);

    // THEN
    expect(table.rowVersion).toBe(1);
    expect(
      table.columns.map(({ name, position, addedAt, droppedAt, kept }) => [name, position, addedAt, droppedAt, kept]),
    ).toEqual([
      ["id", 1, undefined, undefined, undefined],
      ["a", 2, undefined, undefined, undefined],
      ["c", 3, undefined, 1, undefined],
      ["b", 4, 1, undefined, 0],
    ]);
  });

  it("writes a new record without the columns that INSTANT dropped", () => {
    // WHEN
    const server = after(startServer(), [alter(dropColumn), { kind: "insert", values: [40, 1] }]);

    // THEN
    expect(server.table.rows.map(({ version, values }) => [version, values])).toEqual([
      [0, [10, 1, "x"]],
      [0, [20, 3, "yy"]],
      [0, [30, 2, "zzz"]],
      [1, [40, 1, undefined]],
    ]);
  });

  it("says what an update does to the value of a column that INSTANT dropped, as long as the record has it", () => {
    // GIVEN
    const change: Change = { kind: "add column", column: "b", type: { kind: "VARCHAR", length: 10 } };
    const made = after(startServer(), [{ kind: "alter", changes: [change], algorithm: "INPLACE" }, alter(dropColumn)]);
    const updates: Operation[] = [
      { kind: "update", id: 10, column: "a", value: 2 },
      { kind: "update", id: 10, column: "b", value: "x" },
      { kind: "update", id: 10, column: "b", value: "yy" },
    ];

    // WHEN
    const frames = runAll(made, updates);

    // THEN
    expect(frames.map(({ note }) => note)).toEqual([
      "a の値がレコードにあり、大きさも変わらないので、その場で書き換える。INSTANT で消した c の値は残る",
      "値の大きさが変わるので、今の行バージョンの 1 で書き直す。INSTANT で消した c の値は書かない",
      "値の大きさが変わるので、今の行バージョンの 1 で書き直す",
    ]);
    expect(frames.map(({ server }) => server.table.rows[0])).toEqual([
      { version: 0, values: [10, 2, "x", ""] },
      { version: 1, values: [10, 2, undefined, "x"] },
      { version: 1, values: [10, 2, undefined, "yy"] },
    ]);
    expect(rulesOf(frames)).toEqual(["update-old-record/cases.1", "update-old-record/otherwise", ""]);
  });

  it("does not advance the row version of an empty table", () => {
    // WHEN
    const { table } = after(emptyServer(), [alter(addColumn)]);

    // THEN
    expect(table.rowVersion).toBe(0);
    expect(table.columns.map(({ kept }) => kept)).toEqual([undefined, undefined, undefined, undefined]);
  });

  describe("examples", () => {
    const of = (title: string): Frame[] => {
      const example = examples.find((one) => one.title === title);
      if (example === undefined) throw new Error(`no example ${title}`);
      return runAll(example.server, example.operations);
    };
    const committed = "transaction-sync";
    const replayed = "replay-after-commit replay-order";
    const rebuilt = (...build: string[]): string[] => [
      "inplace-phases prepare-ddl-log rebuilt-row-version",
      "allocate-row-log",
      ...build,
      "flush-before-apply",
      "",
      "inplace-phases",
      "inplace-ddl-log/rows.2",
      "commit-rebuild",
      "commit-rebuild",
      committed,
      replayed,
    ];
    const inOrder = "keep-scan-order bulk-load-no-redo";
    const copied = (...inserted: string[]): string[] => [
      "rebuilt-row-version",
      "set-copy-mark",
      ...inserted,
      "clear-copy-mark",
      "",
      "",
      committed,
      replayed,
    ];
    const three = <T>(one: T): T[] => [one, one, one];
    const column = "alter-method/rows.1";
    const mixedRebuild = "instant-whole-statement whole-statement-method/cases.2";
    const mixedCopy = "instant-whole-statement whole-statement-method/cases.1";
    const inPlace = "instant-whole-statement whole-statement-method/otherwise";
    const instant = ["bump-row-version", "instant-definition keep-default", committed];

    it.each<[string, string[]]>([
      [
        "ADD COLUMN の後に、挿入、更新、読み取り",
        [
          column,
          "instant-fallback/otherwise",
          ...instant,
          "",
          "update-old-record/cases.1",
          "update-old-record/otherwise",
          "read-old-record",
          "",
          "read-old-record",
          "",
        ],
      ],
      [
        "DROP COLUMN",
        [column, "instant-fallback/otherwise", "bump-row-version", "instant-definition", committed, ...three("")],
      ],
      [
        "DROP COLUMN の後に、更新",
        [
          column,
          "instant-fallback/otherwise",
          "bump-row-version",
          "instant-definition",
          committed,
          "update-old-record/cases.1",
          "update-old-record/otherwise",
          ...three(""),
        ],
      ],
      ["RENAME COLUMN", [column, "", "instant-definition", committed]],
      ["ADD INDEX", ["alter-method/rows.2", inPlace, "inplace-phases", "", committed]],
      ["DROP INDEX", ["alter-method/rows.3", inPlace, "inplace-phases", "inplace-ddl-log/rows.1", committed, replayed]],
      [
        "VARCHAR(10) を VARCHAR(20) に伸ばす",
        ["alter-method/rows.8 varchar-length/rows.3", inPlace, "inplace-phases", "", committed],
      ],
      ["DROP FOREIGN KEY", ["alter-method/rows.11", inPlace, "inplace-phases", "", committed]],
      [
        "他のテーブルの外部キーが参照するカラムの RENAME COLUMN",
        [column, "rename-referenced-column", "inplace-phases", "", committed],
      ],
      ["ADD COLUMN に ALGORITHM=INPLACE を指定", [column, "instant-fallback/cases.1", ...rebuilt(inOrder)]],
      ["空のテーブルへの ADD COLUMN", [column, "instant-fallback/cases.2", ...rebuilt(inOrder)]],
      [
        "消したカラムを含む数が、上限を超える ADD COLUMN",
        [column, column, "instant-fallback/cases.3", ...rebuilt(inOrder)],
      ],
      [
        "行バージョンが上限のテーブルへの ADD COLUMN",
        [column, "instant-fallback/cases.4", ...rebuilt(`${inOrder} read-old-record`)],
      ],
      [
        "大きいカラムを消して、別の大きいカラムを足す",
        [column, column, "instant-fallback/cases.5", ...rebuilt(inOrder)],
      ],
      ["ADD COLUMN と ADD INDEX を同時に指定", [column, "alter-method/rows.2", mixedRebuild, ...rebuilt(inOrder)]],
      [
        "DROP PRIMARY KEY と ADD PRIMARY KEY を同時に指定",
        [
          "alter-method/rows.5 drop-primary-key/rows.2",
          "alter-method/rows.4",
          mixedRebuild,
          ...rebuilt("", "", "bulk-load-no-redo"),
        ],
      ],
      ["INT を VARCHAR に変える", ["alter-method/rows.6", mixedCopy, ...copied(...three("copy-insert"))]],
      ["VARCHAR(63) を VARCHAR(64) に伸ばす", ["varchar-length/rows.2", mixedCopy, ...copied(...three("copy-insert"))]],
      ["VARCHAR(20) を VARCHAR(10) に縮める", ["varchar-length/rows.1", mixedCopy, ...copied(...three("copy-insert"))]],
      [
        "ADD FOREIGN KEY",
        ["alter-method/rows.10 add-foreign-key", mixedCopy, ...copied(...three("copy-insert alter-method/rows.10"))],
      ],
      ["ADD COLUMN に ALGORITHM=COPY を指定", ["method-by-algorithm/rows.3", ...copied(...three("copy-insert"))]],
      ["行バージョンが上限のテーブルに、ALGORITHM=INSTANT を指定", [column, "instant-error"]],
      ["COPY でしかできない変更に、ALGORITHM=INPLACE を指定", ["alter-method/rows.6", "method-by-algorithm/rows.2"]],
      [
        "外部キーのカラムの RENAME COLUMN に、ALGORITHM=COPY を指定",
        ["method-by-algorithm/rows.3", "copy-foreign-key-column"],
      ],
      ["DROP PRIMARY KEY だけを指定", ["drop-primary-key/rows.1"]],
      ["ADD PRIMARY KEY だけを指定", ["add-primary-key"]],
      ["カラムの数の上限を超える ADD COLUMN", [column, "visible-column-limit"]],
      ["行の大きさの上限を超える ADD COLUMN", [column, "instant-fallback/cases.5", ""]],
      [
        "参照先に無い値がある ADD FOREIGN KEY",
        [
          "alter-method/rows.10 add-foreign-key",
          mixedCopy,
          "rebuilt-row-version",
          "set-copy-mark",
          "copy-insert alter-method/rows.10",
          "alter-method/rows.10",
          "create-rollback",
        ],
      ],
    ])("shows for %s the rules that apply", (title, expected) => {
      // WHEN
      const frames = of(title);

      // THEN
      expect(rulesOf(frames)).toEqual(expected);
    });

    it("runs every operation of every example, with the outcome that its group names", () => {
      for (const { server, operations, group } of examples) {
        operations.reduce((now, operation) => {
          // THEN
          expect(canRun(now, operation)).toBe(true);
          return after(now, [operation]);
        }, server);
        const { method, error } = after(server, operations.slice(0, 1)).statement ?? {};
        const groups = {
          instant: "INSTANT",
          "in-place": "INPLACE (作り直さない)",
          rebuild: "INPLACE (作り直す)",
          copy: "COPY",
        };
        expect(error === undefined && method !== undefined ? groups[method] : "エラー").toBe(group);
      }
    });

    it("keeps the old row version of a record that is updated in place, and writes the default of another", () => {
      // WHEN
      const { table, read } = lastOf(of("ADD COLUMN の後に、挿入、更新、読み取り"));

      // THEN
      expect(table.rows.map(({ version, values }) => [version, values])).toEqual([
        [0, [10, 2, "x"]],
        [1, [20, 3, "yy", 7]],
        [0, [30, 2, "zzz"]],
        [1, [40, 1, "x", 5]],
      ]);
      expect(read?.map((values) => values.at(-1))).toEqual([
        { value: 0, isKept: true },
        { value: 7, isKept: false },
        { value: 0, isKept: true },
        { value: 5, isKept: false },
      ]);
    });

    it("sorts the entries by the new primary key before it loads them", () => {
      // WHEN
      const frames = of("DROP PRIMARY KEY と ADD PRIMARY KEY を同時に指定");

      // THEN
      const collected = frames.flatMap(({ server }) => (server.collected === undefined ? [] : [server.collected]));
      const [scanned, sorted] = collected.map((rows) => rows.map(({ values }) => values));
      expect(scanned).toEqual([
        [1, 10, "x"],
        [3, 20, "yy"],
        [2, 30, "zzz"],
      ]);
      expect(sorted).toEqual([
        [1, 10, "x"],
        [2, 30, "zzz"],
        [3, 20, "yy"],
      ]);
      expect(lastOf(frames).table.rows.map(({ values }) => values)).toEqual(sorted);
      const steps = frames.flatMap(({ path }) => path.filter(({ flow }) => flow === "build-index"));
      expect(steps.map(({ step }) => step)).toEqual([
        "is-order-kept",
        "scan",
        "sort",
        "bulk-load",
        "flush-pages",
        "is-mark-skipped",
        "write-load-mark",
      ]);
    });

    it("stops COPY at the row whose value has no parent, and drops the intermediate table", () => {
      // WHEN
      const frames = of("参照先に無い値がある ADD FOREIGN KEY");

      // THEN
      const [stopped, rolledBack] = frames.slice(-2);
      expect(stopped.server.other?.rows).toHaveLength(1);
      expect(rolledBack.server.other).toBeUndefined();
      expect(rolledBack.server.table.foreignKeys).toEqual([]);
    });
  });

  it("names the steps of the flows that a rebuild and COPY pass", () => {
    // WHEN
    const passed = (["INPLACE", "COPY"] as const).map((algorithm) =>
      run(startServer(), { kind: "alter", changes: [addColumn], algorithm }).flatMap(({ path }) =>
        path.map(({ flow, step, answer }) => `${flow}.${step}${answer ? `:${answer}` : ""}`),
      ),
    );

    // THEN
    expect(passed).toEqual([
      [
        "inplace.instruct-prepare",
        "inplace.is-rebuild:yes",
        "inplace.create-new-table",
        "inplace.create-btree",
        "inplace.allocate-row-log",
        "inplace.instruct-main",
        "inplace.build",
        "build-index.is-order-kept:yes",
        "build-index.load-in-scan-order",
        "build-index.flush-pages",
        "build-index.is-mark-skipped:no",
        "build-index.write-load-mark",
        "inplace.write-row-log",
        "inplace.apply-row-log",
        "inplace.instruct-commit",
        "inplace.apply-rest",
        "inplace.write-ddl-log",
        "inplace.is-rebuilt:yes",
        "inplace.swap-tables",
        "inplace.drop-old-table",
      ],
      [
        "copy.create-intermediate-table",
        "copy.set-mark",
        "copy.copy-rows",
        "copy.clear-mark",
        "copy.swap-tables",
        "copy.drop-original-table",
      ],
    ]);
  });
});
