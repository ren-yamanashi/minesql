import type { Statement } from "../server";
import type { Operation } from "../simulate/run";

/**
 * What the flows `create-table`, `drop-table` and `rename-table` do one after another: the kind of the record that a
 * step writes, and the part of the table that it changes.
 */
const STEPS: Record<Statement["kind"], { record?: string; changes?: "file" | "format" | "tree" }[]> = {
  create: [
    { record: "ファイルの削除" },
    { changes: "file" },
    { record: "内部形式の破棄", changes: "format" },
    { record: "B+Tree の解放", changes: "tree" },
    { record: "B+Tree の解放", changes: "tree" },
  ],
  drop: [{ record: "動的メタデータの控えの削除", changes: "format" }, { record: "ファイルの削除" }],
  rename: [
    { record: "ファイルの名前の変更" },
    { changes: "file" },
    { record: "内部形式の名前の変更" },
    { changes: "format" },
  ],
};

type Table = { file?: string; trees: number; format?: string; hasMetadata: boolean; isLeft?: boolean };
type Left = { id: number; kind: string; table: number };
type Doing = { statement: Statement; table: number; done: number; records: Left[] };

/** The tables and the records that wait for a replay, as the rules of the model call for them. */
export class ByRules {
  /** The names of the tables whose definitions are committed, by their IDs. */
  readonly names = new Map<number, string>([[1, "t"]]);
  readonly tables = new Map<number, Table>([[1, { file: "t", trees: 2, format: "t", hasMetadata: true }]]);
  /** The records that a replay takes, from the oldest. */
  left: Left[] = [];
  nextRecord = 5;
  failsNextDelete = false;
  /** Whether the last statement was committed and the replay after it is over. */
  isSuccess = false;
  private nextTable = 2;
  doing?: Doing;
  private isStarting = false;
  private isCommitted = false;

  apply(operation: Operation): void {
    switch (operation.kind) {
      case "begin":
        return this.begin(operation.statement);
      case "fail next delete":
        this.failsNextDelete = operation.isOn;
        return;
      case "advance":
        return this.advance();
      case "commit":
        return this.end(true);
      case "roll back":
        return this.end(false);
      case "replay":
        this.carryOut();
        this.left.pop();
        return this.settle();
      case "replay and crash":
        this.carryOut();
        return this.crash();
      case "crash":
        return this.crash();
      case "start":
        // Rule `rollback-dictionary-first`: the DDL that the crash cut is rolled back before the replay
        this.isStarting = true;
        this.end(false);
        return this.settle();
    }
  }

  private begin(statement: Statement): void {
    const known = [...this.names].find(([, name]) => name === statement.name)?.[0];
    const table = known ?? this.nextTable++;
    const now = this.tables.get(table) ?? { trees: 0, hasMetadata: false };
    // The storage engine works on an internal format that it builds from the definition
    this.tables.set(table, known === undefined ? now : { ...now, format: statement.name });
    this.doing = { statement, table, done: 0, records: [] };
    this.isSuccess = false;
    this.isCommitted = false;
  }

  private advance(): void {
    if (this.doing === undefined) return;
    const { statement, table, records } = this.doing;
    const { record, changes } = STEPS[statement.kind][this.doing.done];
    this.doing.done += 1;
    if (record !== undefined) records.push({ id: this.nextRecord++, kind: record, table });
    const now = this.of(table);
    const name = statement.kind === "rename" ? statement.to : statement.name;
    if (changes === "file") now.file = name;
    if (changes === "format") now.format = statement.kind === "drop" ? undefined : name;
    if (changes === "tree") now.trees += 1;
  }

  /** Rule `write-by-operation`: a commit leaves the records of a deletion, and a rollback leaves those of the others. */
  private end(isCommitted: boolean): void {
    if (this.doing === undefined) return;
    const { statement, table, records } = this.doing;
    const isDeletion = statement.kind === "drop";
    if (isCommitted === isDeletion) this.left = records;
    if (isCommitted && isDeletion) this.names.delete(table);
    else if (isCommitted) this.names.set(table, statement.kind === "rename" ? statement.to : statement.name);
    this.doing = undefined;
    this.isCommitted = isCommitted;
    this.settle();
  }

  /** Rules `replay-order`, `record-contents` and `replay-format-at-startup`, for the newest record. */
  private carryOut(): void {
    const { kind, table } = this.left[this.left.length - 1];
    const now = this.of(table);
    // Undoing gives a table the name of its definition, and takes everything from one that has none
    const name = this.names.get(table);
    if (kind === "B+Tree の解放") now.trees = this.left.filter((one) => one.kind === kind).length - 1;
    // Rule `replay-failure`: a deletion that fails leaves the file, and the replay goes on
    const isFailed = kind === "ファイルの削除" && now.file !== undefined && this.failsNextDelete;
    if (isFailed) {
      now.isLeft = true;
      this.failsNextDelete = false;
    } else if (kind === "ファイルの削除") Object.assign(now, { file: undefined, trees: 0, isLeft: undefined });
    if (kind === "ファイルの名前の変更") now.file = name;
    if (kind === "動的メタデータの控えの削除") now.hasMetadata = false;
    if (kind.startsWith("内部形式") && !this.isStarting) now.format = name;
  }

  private crash(): void {
    this.isStarting = false;
    this.isCommitted = false;
    this.isSuccess = false;
    for (const table of this.tables.values()) table.format = undefined;
  }

  /** Forgets a table that has no definition once no record is about it. */
  private settle(): void {
    if (this.left.length > 0 || this.doing !== undefined) return;
    this.isStarting = false;
    this.isSuccess = this.isCommitted;
    for (const [id, { isLeft }] of this.tables) if (!this.names.has(id) && !isLeft) this.tables.delete(id);
  }

  private of(id: number): Table {
    const table = this.tables.get(id);
    if (table === undefined) throw new Error(`no table ${id}`);
    return table;
  }
}
