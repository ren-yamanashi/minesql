import { describe, expect, it } from "vite-plus/test";
import { type Table, tableOf } from "./server";
import { type Change, changesFor, changeText, statementText } from "./statement";

describe("statementText", () => {
  it.each<[Change, string]>([
    [{ kind: "add column", column: "b", type: { kind: "INT" } }, "ADD COLUMN b INT"],
    [{ kind: "drop column", column: "c" }, "DROP COLUMN c"],
    [{ kind: "rename column", column: "c", to: "d" }, "RENAME COLUMN c TO d"],
    [{ kind: "modify column", column: "c", type: { kind: "VARCHAR", length: 20 } }, "MODIFY COLUMN c VARCHAR(20)"],
    [{ kind: "add index", name: "i2", column: "c" }, "ADD INDEX i2 (c)"],
    [{ kind: "drop index", name: "i1", column: "a" }, "DROP INDEX i1"],
    [{ kind: "add foreign key", name: "f1", column: "a" }, "ADD CONSTRAINT f1 FOREIGN KEY (a) REFERENCES p (id)"],
    [{ kind: "drop foreign key", name: "f1", column: "a" }, "DROP FOREIGN KEY f1"],
    [{ kind: "add primary key", columns: ["a", "id"] }, "ADD PRIMARY KEY (a, id)"],
    [{ kind: "drop primary key" }, "DROP PRIMARY KEY"],
  ])("writes %o", (change, expected) => {
    // WHEN
    const text = statementText({ changes: [change] });

    // THEN
    expect(text).toBe(`ALTER TABLE t ${expected}`);
  });

  it("writes the changes and then the algorithm", () => {
    // GIVEN
    const changes: Change[] = [{ kind: "drop primary key" }, { kind: "drop column", column: "c" }];

    // WHEN
    const text = statementText({ changes, algorithm: "COPY" });

    // THEN
    expect(text).toBe("ALTER TABLE t DROP PRIMARY KEY, DROP COLUMN c, ALGORITHM=COPY");
  });
});

describe("changesFor", () => {
  const textsFor = (table: Table, before: Change[] = []): string[] => changesFor(table, before).map(changeText);

  it("offers each kind of change for the columns that can have it", () => {
    // WHEN
    const texts = textsFor(tableOf(10));

    // THEN
    expect(texts).toEqual([
      "ADD COLUMN b INT",
      "ADD COLUMN b VARCHAR(10)",
      "ADD COLUMN b VARCHAR(1500)",
      "RENAME COLUMN id TO b",
      "RENAME COLUMN a TO b",
      "MODIFY COLUMN a VARCHAR(20)",
      "DROP INDEX i1",
      "ADD CONSTRAINT f1 FOREIGN KEY (a) REFERENCES p (id)",
      "RENAME COLUMN c TO b",
      "MODIFY COLUMN c VARCHAR(20)",
      "MODIFY COLUMN c VARCHAR(63)",
      "MODIFY COLUMN c VARCHAR(64)",
      "DROP COLUMN c",
      "ADD INDEX i2 (c)",
      "DROP PRIMARY KEY",
      "ADD PRIMARY KEY (a, id)",
    ]);
  });

  it("does not offer an index on a column that is too long for one", () => {
    // WHEN
    const texts = textsFor(tableOf(1500));

    // THEN
    expect(texts).not.toContain("ADD INDEX i2 (c)");
  });

  it("offers an index on a column of the longest length that MODIFY COLUMN can name", () => {
    // WHEN
    const texts = textsFor(tableOf(64));

    // THEN
    expect(texts).toContain("ADD INDEX i2 (c)");
  });

  it("offers no foreign key on a VARCHAR column, even with an index", () => {
    // GIVEN
    const table = { ...tableOf(10), indexes: [{ name: "i1", column: "c" }] };

    // WHEN
    const texts = textsFor(table).filter((text) => /\bc\b|i1/.test(text));

    // THEN
    expect(texts).toEqual([
      "RENAME COLUMN c TO b",
      "MODIFY COLUMN c VARCHAR(20)",
      "MODIFY COLUMN c VARCHAR(63)",
      "MODIFY COLUMN c VARCHAR(64)",
      "DROP INDEX i1",
    ]);
  });

  it("offers for a column with a foreign key only its name and the foreign key", () => {
    // GIVEN
    const table = { ...tableOf(10), foreignKeys: [{ name: "f1", column: "a" }] };

    // WHEN
    const texts = textsFor(table).filter((text) => /\ba\b|f1|i1/.test(text));

    // THEN
    expect(texts).toEqual(["RENAME COLUMN a TO b", "DROP FOREIGN KEY f1", "ADD PRIMARY KEY (a, id)"]);
  });

  it("goes back from a primary key of two columns to one, and lets the index of its column be dropped", () => {
    // GIVEN
    const table = { ...tableOf(10), primaryKey: ["a", "id"] };

    // WHEN
    const texts = textsFor(table).filter((text) => /PRIMARY|INDEX i1/.test(text));

    // THEN
    expect(texts).toEqual(["DROP INDEX i1", "DROP PRIMARY KEY", "ADD PRIMARY KEY (id)"]);
  });

  it("does not drop the primary key that a foreign key of another table refers to", () => {
    // WHEN
    const texts = textsFor({ ...tableOf(10), referenced: "id" });

    // THEN
    expect(texts).not.toContain("DROP PRIMARY KEY");
  });

  it("offers a second change with no name in common with the first, and no third one", () => {
    // GIVEN
    const [first, second]: Change[] = [{ kind: "drop index", name: "i1", column: "a" }, { kind: "drop primary key" }];

    // WHEN
    const seconds = textsFor(tableOf(10), [first]);
    const thirds = textsFor(tableOf(10), [first, second]);

    // THEN
    expect(seconds.filter((text) => /\ba\b|i1/.test(text))).toEqual([]);
    expect(seconds).toContain("DROP COLUMN c");
    expect(thirds).toEqual([]);
  });
});
