import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import {
  COLUMN_LIMIT,
  fileName,
  FIRST_ROOT,
  type IndexName,
  INDEXES,
  type LogRecord,
  type NewRecord,
  type Statement,
} from "../server";
import type { FrameInput, Trace } from "./trace";

const STATEMENTS = { create: "CREATE TABLE", drop: "DROP TABLE", rename: "RENAME TABLE" } as const;

export const isOverColumnLimit = (statement: Statement): boolean =>
  statement.kind === "create" && statement.isOverColumnLimit === true;

function restText(statement: Statement): string {
  if (statement.kind === "rename") return ` TO ${statement.to}`;
  return isOverColumnLimit(statement) ? ` (カラムは ${COLUMN_LIMIT + 1} 個)` : "";
}

export const statementText = (statement: Statement): string =>
  `${STATEMENTS[statement.kind]} ${statement.name}${restText(statement)}`;

type Step = (trace: Trace) => void;

const ofWay: RuleRef = { rule: "write-by-operation", part: "rows.2" };

/** Writes a record that a rollback leaves once the DDL has deleted it, for the replay to undo what the DDL does. */
function recordUndo(trace: Trace, record: NewRecord, { path, rules = [], ...frame }: FrameInput): void {
  const id = trace.insert(record);
  trace.show({
    ...frame,
    path,
    note: `別のトランザクションが記録 ${id} (${record.kind}) を挿入して、すぐにコミットする`,
    rules: [ofWay, { rule: "kinds-by-operation", part: "rows.2" }, { rule: "record-id" }, ...rules],
    focus: { records: [id] },
  });
}

/** Has the transaction of the DDL delete the record that another transaction inserted for it. */
export function deleteInserted(trace: Trace, { id }: LogRecord): void {
  trace.set({ log: trace.server.log.map((one) => (one.id === id ? { ...one, pending: "deleted" } : one)) });
  trace.show({
    text: "DDL のトランザクションが、挿入された記録を消す",
    note: `記録 ${id} を消した変更は、まだコミットしていない。ロールバックすれば、記録が残る`,
    rules: [ofWay],
    focus: { records: [id] },
  });
}

/** Writes a record that the commit leaves, for the replay to carry it out. */
function recordDeletion(trace: Trace, record: NewRecord, step: string): void {
  const id = trace.insert(record, "inserted");
  trace.show({
    path: visits("drop-table", step),
    note: `DDL のトランザクションが、記録 ${id} (${record.kind}) を挿入する。まだコミットしていない`,
    rules: [
      { rule: "write-by-operation", part: "rows.1" },
      { rule: "kinds-by-operation", part: "rows.1" },
      { rule: "record-id" },
    ],
    focus: { records: [id], files: [record.space ?? 0], metadata: [record.table ?? 0] },
  });
}

const createTree =
  (of: IndexName, at: number): Step =>
  (trace) => {
    const { table } = trace.ddl;
    const [index, root] = [trace.server.nextIndex, FIRST_ROOT + at];
    trace.set({
      files: trace.server.files.map((file) =>
        file.space === table ? { ...file, trees: [...file.trees, { index, root, of }] } : file,
      ),
      nextIndex: index + 1,
    });
    trace.show({ text: `${of}の B+Tree を作る`, focus: { files: [table] } });
    recordUndo(
      trace,
      { kind: "B+Tree の解放", space: table, page: root, index },
      { path: visits("create-table", "create-btree"), text: `${of}の B+Tree の解放を、DDL ログに記録する` },
    );
  };

const create = (statement: Statement): Step[] => [
  (trace) =>
    recordUndo(
      trace,
      { kind: "ファイルの削除", space: trace.ddl.table, oldPath: fileName(statement.name) },
      { path: visits("create-table", "record-file-deletion") },
    ),
  (trace) => {
    const { table } = trace.ddl;
    trace.set({ files: [...trace.server.files, { space: table, name: fileName(statement.name), trees: [] }] });
    trace.show({ path: visits("create-table", "create-file"), focus: { files: [table] } });
  },
  (trace) => {
    const { table } = trace.ddl;
    trace.set({ formats: [...trace.server.formats, { table, name: statement.name }] });
    trace.show({ text: "テーブルの内部形式を組み立てる", focus: { formats: [table] } });
    recordUndo(
      trace,
      { kind: "内部形式の破棄", table, newPath: statement.name },
      {
        path: visits("create-table", "build-format"),
        text: "内部形式の破棄を、DDL ログに記録する",
        rules: [{ rule: "discard-name" }],
      },
    );
  },
  ...INDEXES.map(createTree),
];

const drop = (statement: Statement): Step[] => [
  (trace) => {
    const { table } = trace.ddl;
    trace.set({ formats: trace.server.formats.filter((one) => one.table !== table) });
    trace.show({ path: visits("drop-table", "discard-format"), note: "定義とファイルは、まだ残っている" });
    recordDeletion(trace, { kind: "動的メタデータの控えの削除", table }, "record-metadata-deletion");
  },
  (trace) =>
    recordDeletion(
      trace,
      { kind: "ファイルの削除", space: trace.ddl.table, oldPath: fileName(statement.name) },
      "record-file-deletion",
    ),
];

const rename = ({ name, to }: Extract<Statement, { kind: "rename" }>): Step[] => [
  (trace) =>
    recordUndo(
      trace,
      { kind: "ファイルの名前の変更", space: trace.ddl.table, oldPath: fileName(to), newPath: fileName(name) },
      { path: visits("rename-table", "record-file-rename"), rules: [{ rule: "rename-names" }] },
    ),
  (trace) => {
    const { table } = trace.ddl;
    const files = trace.server.files.map((file) => (file.space === table ? { ...file, name: fileName(to) } : file));
    trace.set({ files });
    trace.show({ path: visits("rename-table", "rename-file"), focus: { files: [table] } });
  },
  (trace) =>
    recordUndo(
      trace,
      { kind: "内部形式の名前の変更", table: trace.ddl.table, oldPath: to, newPath: name },
      { path: visits("rename-table", "record-format-rename"), rules: [{ rule: "rename-names" }] },
    ),
  (trace) => {
    const { table } = trace.ddl;
    trace.set({ formats: trace.server.formats.map((one) => (one.table === table ? { ...one, name: to } : one)) });
    trace.show({ path: visits("rename-table", "rename-format"), focus: { formats: [table] } });
  },
];

/** What the storage engine does for the statement, one step of its flow after another. */
export const stepsOf = (statement: Statement): Step[] =>
  statement.kind === "create" ? create(statement) : statement.kind === "drop" ? drop(statement) : rename(statement);

/** Short names of the steps, for the picture. */
export const STEP_NAMES: Record<Statement["kind"], readonly string[]> = {
  create: [
    "ファイルの削除を記録",
    "ファイルを作る",
    "内部形式を組み立て、破棄を記録",
    ...INDEXES.map((of) => `${of}の B+Tree`),
  ],
  drop: ["控えの削除を記録", "ファイルの削除を記録"],
  rename: [
    "ファイルの名前の変更を記録",
    "ファイルの名前を変える",
    "内部形式の名前の変更を記録",
    "内部形式の名前を変える",
  ],
};
