/** The names that the tables of this page can have. */
export const NAMES = ["t", "u", "v"] as const;
export type Name = (typeof NAMES)[number];

/** The kinds of the records of the DDL log, in the order of the rows of the rule `record-contents`. */
export const KINDS = [
  "B+Tree の解放",
  "ファイルの削除",
  "ファイルの名前の変更",
  "動的メタデータの控えの削除",
  "内部形式の名前の変更",
  "内部形式の破棄",
] as const;
export type Kind = (typeof KINDS)[number];

export const INDEXES = ["主キー", "セカンダリインデックス"] as const;
export type IndexName = (typeof INDEXES)[number];

/** A B+Tree in the file of a table, by the ID of its index and the page number of its root. */
export type Tree = { index: number; root: number; of: IndexName };
export type TableFile = {
  space: number;
  name: string;
  trees: readonly Tree[];
  /** The replay failed to delete the file, which belongs to no table. */
  isLeft?: boolean;
};
/** The internal format of a table, which only the memory has. */
export type Format = { table: number; name: Name };
export type Definition = { table: number; name: Name };

export type LogRecord = {
  id: number;
  kind: Kind;
  space?: number;
  page?: number;
  index?: number;
  table?: number;
  oldPath?: string;
  newPath?: string;
  /** What the transaction of the DDL did to the record and has not committed yet. */
  pending?: "inserted" | "deleted";
};
export type NewRecord = Omit<LogRecord, "id" | "pending">;

export type Statement =
  | { kind: "create"; name: Name }
  | { kind: "drop"; name: Name }
  | { kind: "rename"; name: Name; to: Name };
/** The DDL that is in progress, or whose records are yet to be replayed. */
export type Ddl = { statement: Statement; table: number; done: number; end?: "committed" | "rolled back" };

export type Server = {
  /** Replaying after the end of a DDL and replaying at the startup are apart, since they take different records. */
  phase: "idle" | "ddl" | "replaying" | "stopped" | "starting";
  ddl?: Ddl;
  files: readonly TableFile[];
  formats: readonly Format[];
  definitions: readonly Definition[];
  /** The IDs of the tables that have a row in the backup of the dynamic metadata. */
  metadata: readonly number[];
  log: readonly LogRecord[];
  /** The next deletion of a file fails, once. */
  failsNextDelete: boolean;
  /** The result of the last statement, after the replay that follows it. */
  result?: "成功";
  nextRecord: number;
  nextTable: number;
  nextIndex: number;
};

export const fileName = (name: Name): string => `${name}.ibd`;

/** The page number of the root of the clustered index in the file of a table. The next index takes the next page. */
export const FIRST_ROOT = 4;

/** A server before its first table. */
export const emptyServer = (): Server => ({
  phase: "idle",
  files: [],
  formats: [],
  definitions: [],
  metadata: [],
  log: [],
  failsNextDelete: false,
  nextRecord: 1,
  nextTable: 1,
  nextIndex: 1,
});

/** A server whose table `t` was made by the DDL that wrote the records 1 to 4. */
export const startServer = (): Server => ({
  ...emptyServer(),
  files: [{ space: 1, name: fileName("t"), trees: INDEXES.map((of, at) => ({ index: 1 + at, root: 4 + at, of })) }],
  formats: [{ table: 1, name: "t" }],
  definitions: [{ table: 1, name: "t" }],
  metadata: [1],
  nextRecord: 5,
  nextTable: 2,
  nextIndex: 3,
});

export const definitionOf = (server: Server, name: Name): Definition | undefined =>
  server.definitions.find((one) => one.name === name);

/** The columns of a record that its kind uses, with their values. */
export function contentsOf({ space, page, index, table, oldPath, newPath }: LogRecord): string[] {
  const columns = { space_id: space, page_no: page, index_id: index, table_id: table };
  return [
    ...Object.entries(columns).flatMap(([name, value]) => (value === undefined ? [] : [`${name} ${value}`])),
    ...(oldPath === undefined ? [] : [`old_file_path ${oldPath}`]),
    ...(newPath === undefined ? [] : [`new_file_path ${newPath}`]),
  ];
}
