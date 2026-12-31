import { FIRST_ROWS } from "./scale";
import { emptyServer, type Server, serverOf, startServer, tableOf } from "./server";
import { after, type Operation } from "./simulate/run";
import type { Algorithm, Change } from "./statement";

export const GROUPS = ["INSTANT", "INPLACE (作り直さない)", "INPLACE (作り直す)", "COPY", "エラー"] as const;
export type Example = {
  title: string;
  group: (typeof GROUPS)[number];
  server: Server;
  operations: readonly Operation[];
};

const alter = (changes: readonly Change[], algorithm?: Algorithm): Operation => ({ kind: "alter", changes, algorithm });
const addInt = (column: string): Change => ({ kind: "add column", column, type: { kind: "INT" } });
const addLong = (column: string): Change => ({ kind: "add column", column, type: { kind: "VARCHAR", length: 1500 } });
const drop = (column: string): Change => ({ kind: "drop column", column });
const modify = (column: string, length: number): Change => ({
  kind: "modify column",
  column,
  type: { kind: "VARCHAR", length },
});
const dropKey: Change = { kind: "drop primary key" };
const addKey: Change = { kind: "add primary key", columns: ["a", "id"] };
const addForeignKey: Change = { kind: "add foreign key", name: "f1", column: "a" };
const addIndex: Change = { kind: "add index", name: "i2", column: "c" };
const read: Operation = { kind: "read" };

const wide = (length: number): Server => serverOf(tableOf(length));
const referenced: Server = serverOf({ ...tableOf(10), referenced: "id" });
const orphaned: Server = serverOf(tableOf(10, [FIRST_ROWS[0], [20, 9, "yy"], FIRST_ROWS[2]]));
const withForeignKey = after(startServer(), [alter([addForeignKey])]);
// Made anew, the table has two VARCHAR columns, so that an update can change a size after one of them is dropped
const withText = after(startServer(), [
  alter([{ kind: "add column", column: "b", type: { kind: "VARCHAR", length: 10 } }], "INPLACE"),
]);
// Two statements add and drop two columns each, so that only the dropped ones reach the limit
const manyDropped = after(startServer(), [alter([addInt("b"), addInt("d")]), alter([drop("b"), drop("d")])]);
const lastVersion = after(startServer(), [alter([addInt("b")]), alter([drop("b")]), alter([addInt("d")])]);
const manyColumns = after(startServer(), [alter([addInt("b"), addInt("d")]), alter([addInt("e")])]);

/** Statements with each way to be carried out, and what makes the server take it. */
export const examples: readonly Example[] = [
  {
    title: "ADD COLUMN の後に、挿入、更新、読み取り",
    group: "INSTANT",
    server: startServer(),
    operations: [
      alter([addInt("b")]),
      { kind: "insert", values: [40, 1, "x", 5] },
      { kind: "update", id: 10, column: "a", value: 2 },
      { kind: "update", id: 20, column: "b", value: 7 },
      read,
    ],
  },
  { title: "DROP COLUMN", group: "INSTANT", server: startServer(), operations: [alter([drop("c")]), read] },
  {
    title: "DROP COLUMN の後に、更新",
    group: "INSTANT",
    server: withText,
    operations: [
      alter([drop("c")]),
      { kind: "update", id: 10, column: "a", value: 2 },
      { kind: "update", id: 20, column: "b", value: "x" },
      read,
    ],
  },
  {
    title: "RENAME COLUMN",
    group: "INSTANT",
    server: startServer(),
    operations: [alter([{ kind: "rename column", column: "c", to: "b" }])],
  },
  {
    title: "ADD INDEX",
    group: "INPLACE (作り直さない)",
    server: startServer(),
    operations: [alter([addIndex])],
  },
  {
    title: "DROP INDEX",
    group: "INPLACE (作り直さない)",
    server: startServer(),
    operations: [alter([{ kind: "drop index", name: "i1", column: "a" }])],
  },
  {
    title: "VARCHAR(10) を VARCHAR(20) に伸ばす",
    group: "INPLACE (作り直さない)",
    server: startServer(),
    operations: [alter([modify("c", 20)])],
  },
  {
    title: "DROP FOREIGN KEY",
    group: "INPLACE (作り直さない)",
    server: withForeignKey,
    operations: [alter([{ kind: "drop foreign key", name: "f1", column: "a" }])],
  },
  {
    title: "他のテーブルの外部キーが参照するカラムの RENAME COLUMN",
    group: "INPLACE (作り直さない)",
    server: referenced,
    operations: [alter([{ kind: "rename column", column: "id", to: "b" }])],
  },
  {
    title: "ADD COLUMN に ALGORITHM=INPLACE を指定",
    group: "INPLACE (作り直す)",
    server: startServer(),
    operations: [alter([addInt("b")], "INPLACE")],
  },
  {
    title: "空のテーブルへの ADD COLUMN",
    group: "INPLACE (作り直す)",
    server: emptyServer(),
    operations: [alter([addInt("b")])],
  },
  {
    title: "消したカラムを含む数が、上限を超える ADD COLUMN",
    group: "INPLACE (作り直す)",
    server: manyDropped,
    operations: [alter([addInt("e"), addInt("f")])],
  },
  {
    title: "行バージョンが上限のテーブルへの ADD COLUMN",
    group: "INPLACE (作り直す)",
    server: lastVersion,
    operations: [alter([addInt("e")])],
  },
  {
    title: "大きいカラムを消して、別の大きいカラムを足す",
    group: "INPLACE (作り直す)",
    server: wide(1500),
    operations: [alter([drop("c"), addLong("b")])],
  },
  {
    title: "ADD COLUMN と ADD INDEX を同時に指定",
    group: "INPLACE (作り直す)",
    server: startServer(),
    operations: [alter([addInt("b"), addIndex])],
  },
  {
    title: "DROP PRIMARY KEY と ADD PRIMARY KEY を同時に指定",
    group: "INPLACE (作り直す)",
    server: startServer(),
    operations: [alter([dropKey, addKey])],
  },
  { title: "INT を VARCHAR に変える", group: "COPY", server: startServer(), operations: [alter([modify("a", 20)])] },
  {
    title: "VARCHAR(63) を VARCHAR(64) に伸ばす",
    group: "COPY",
    server: wide(63),
    operations: [alter([modify("c", 64)])],
  },
  {
    title: "VARCHAR(20) を VARCHAR(10) に縮める",
    group: "COPY",
    server: wide(20),
    operations: [alter([modify("c", 10)])],
  },
  { title: "ADD FOREIGN KEY", group: "COPY", server: startServer(), operations: [alter([addForeignKey])] },
  {
    title: "ADD COLUMN に ALGORITHM=COPY を指定",
    group: "COPY",
    server: startServer(),
    operations: [alter([addInt("b")], "COPY")],
  },
  {
    title: "行バージョンが上限のテーブルに、ALGORITHM=INSTANT を指定",
    group: "エラー",
    server: lastVersion,
    operations: [alter([addInt("e")], "INSTANT")],
  },
  {
    title: "COPY でしかできない変更に、ALGORITHM=INPLACE を指定",
    group: "エラー",
    server: startServer(),
    operations: [alter([modify("a", 20)], "INPLACE")],
  },
  {
    title: "外部キーのカラムの RENAME COLUMN に、ALGORITHM=COPY を指定",
    group: "エラー",
    server: withForeignKey,
    operations: [alter([{ kind: "rename column", column: "a", to: "b" }], "COPY")],
  },
  { title: "DROP PRIMARY KEY だけを指定", group: "エラー", server: startServer(), operations: [alter([dropKey])] },
  { title: "ADD PRIMARY KEY だけを指定", group: "エラー", server: startServer(), operations: [alter([addKey])] },
  {
    title: "カラムの数の上限を超える ADD COLUMN",
    group: "エラー",
    server: manyColumns,
    operations: [alter([addInt("f")])],
  },
  {
    title: "行の大きさの上限を超える ADD COLUMN",
    group: "エラー",
    server: wide(1500),
    operations: [alter([addLong("b")])],
  },
  {
    title: "参照先に無い値がある ADD FOREIGN KEY",
    group: "エラー",
    server: orphaned,
    operations: [alter([addForeignKey])],
  },
];
