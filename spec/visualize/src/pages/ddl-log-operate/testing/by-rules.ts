import { type LogRecord, type Statement, type Thread, THREADS } from "../server";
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
type Left = { id: number; thread: Thread; kind: string; table: number };
type Doing = { statement: Statement; table: number; done: number; records: Left[]; isUndeleted: boolean };
/** What a thread does: its DDL, the records that wait for a replay from the oldest, and how the last DDL ended. */
type Session = { doing?: Doing; left: Left[]; isCommitted: boolean; isSuccess: boolean; isError?: boolean };

/** The tables and the records that wait for a replay, as the rules of the model call for them. */
export class ByRules {
  /** The names of the tables whose definitions are committed, by their IDs. */
  readonly names = new Map<number, string>([[1, "t"]]);
  readonly tables = new Map<number, Table>([[1, { file: "t", trees: 2, format: "t", hasMetadata: true }]]);
  nextRecord = 5;
  failsNextDelete = false;
  thread: Thread = THREADS[0];
  private nextTable = 2;
  private isStarting = false;
  private readonly sessions = new Map<Thread, Session>(
    THREADS.map((thread) => [thread, { left: [], isCommitted: false, isSuccess: false }]),
  );

  /** Whether the last statement of the thread was committed and the replay after it is over. */
  isSuccess(thread: Thread): boolean {
    return this.sessionOf(thread).isSuccess;
  }

  /** Whether the last statement of the thread was an error of the storage engine. */
  isError(thread: Thread): boolean {
    return this.sessionOf(thread).isError === true;
  }

  /** The records of all the threads by their IDs, with what the transaction of a DDL that has not ended did to them. */
  get log(): Pick<LogRecord, "id" | "thread" | "kind" | "pending">[] {
    const records = [...this.sessions.values()].flatMap(({ left, doing }) => [
      ...left.map((record) => ({ record, pending: undefined })),
      ...(doing?.records ?? []).map((record, at, all) => {
        const by = doing?.statement.kind === "drop" ? ("inserted" as const) : ("deleted" as const);
        return { record, pending: doing?.isUndeleted && at === all.length - 1 ? undefined : by };
      }),
    ]);
    return records
      .toSorted((one, other) => one.record.id - other.record.id)
      .map(({ record: { id, thread, kind }, pending }) => ({ id, thread, kind: kind as LogRecord["kind"], pending }));
  }

  apply(operation: Operation): void {
    switch (operation.kind) {
      case "begin":
        return this.begin(operation.statement);
      case "fail next delete":
        this.failsNextDelete = operation.isOn;
        return;
      case "switch":
        this.thread = operation.thread;
        return;
      case "advance":
      case "advance to record":
        return this.advance(operation.kind === "advance to record");
      case "commit":
        this.end(this.thread, true);
        return this.settle();
      case "roll back":
        this.end(this.thread, false);
        return this.settle();
      case "replay":
        return this.remove(this.carryOut());
      case "replay and crash":
        this.carryOut();
        return this.crash();
      case "crash":
        return this.crash();
      case "start":
        // Rule `rollback-dictionary-first`: the DDL that the crash cut is rolled back before the replay
        this.isStarting = true;
        for (const thread of THREADS) this.end(thread, false);
        return this.settle();
    }
  }

  private begin(statement: Statement): void {
    // Rule `create-column-limit`: the statement is an error that makes nothing
    if (statement.kind === "create" && statement.isOverColumnLimit) {
      this.sessions.set(this.thread, { left: [], isCommitted: false, isSuccess: false, isError: true });
      return;
    }
    const known = [...this.names].find(([, name]) => name === statement.name)?.[0];
    const table = known ?? this.nextTable++;
    const now = this.tables.get(table) ?? { trees: 0, hasMetadata: false };
    // The storage engine works on an internal format that it builds from the definition
    this.tables.set(table, known === undefined ? now : { ...now, format: statement.name });
    const doing = { statement, table, done: 0, records: [], isUndeleted: false };
    this.sessions.set(this.thread, { doing, left: [], isCommitted: false, isSuccess: false });
  }

  private advance(stopsAtRecord: boolean): void {
    const { doing } = this.sessionOf(this.thread);
    if (doing === undefined) return;
    const { statement, table, records, isUndeleted } = doing;
    const { record, changes } = STEPS[statement.kind][doing.done];
    doing.isUndeleted = stopsAtRecord;
    if (!stopsAtRecord) doing.done += 1;
    // The step had done all but the deletion of its record
    if (isUndeleted) return;
    if (record !== undefined) records.push({ id: this.nextRecord++, thread: this.thread, kind: record, table });
    const now = this.of(table);
    const name = statement.kind === "rename" ? statement.to : statement.name;
    if (changes === "file") now.file = name;
    if (changes === "format") now.format = statement.kind === "drop" ? undefined : name;
    if (changes === "tree") now.trees += 1;
  }

  /** Rule `write-by-operation`: a commit leaves the records of a deletion, and a rollback leaves those of the others. */
  private end(thread: Thread, isCommitted: boolean): void {
    const session = this.sessionOf(thread);
    if (session.doing === undefined) return;
    const { statement, table, records } = session.doing;
    const isDeletion = statement.kind === "drop";
    if (isCommitted === isDeletion) session.left = records;
    if (isCommitted && isDeletion) this.names.delete(table);
    else if (isCommitted) this.names.set(table, statement.kind === "rename" ? statement.to : statement.name);
    session.doing = undefined;
    session.isCommitted = isCommitted;
  }

  /** Rules `replay-after-commit` and `replay-at-startup`: the records of the thread, or those of all at the startup. */
  private get replayed(): Left[] {
    const sessions = this.isStarting ? [...this.sessions.values()] : [this.sessionOf(this.thread)];
    return sessions.flatMap(({ left }) => left);
  }

  /** Rules `replay-order`, `record-contents` and `replay-format-at-startup`, for the newest record. */
  private carryOut(): Left {
    const newest = this.replayed.reduce((one, other) => (one.id > other.id ? one : other));
    const { kind, table } = newest;
    const now = this.of(table);
    // Undoing gives a table the name of its definition, and takes everything from one that has none
    const name = this.names.get(table);
    if (kind === "B+Tree の解放")
      now.trees = this.replayed.filter((one) => one.kind === kind && one.table === table).length - 1;
    // Rule `replay-failure`: a deletion that fails leaves the file, and the replay goes on
    const isFailed = kind === "ファイルの削除" && now.file !== undefined && this.failsNextDelete;
    if (isFailed) {
      now.isLeft = true;
      this.failsNextDelete = false;
    } else if (kind === "ファイルの削除") Object.assign(now, { file: undefined, trees: 0, isLeft: undefined });
    if (kind === "ファイルの名前の変更") now.file = name;
    if (kind === "動的メタデータの控えの削除") now.hasMetadata = false;
    if (kind.startsWith("内部形式") && !this.isStarting) now.format = name;
    return newest;
  }

  private remove({ id, thread }: Left): void {
    const session = this.sessionOf(thread);
    session.left = session.left.filter((one) => one.id !== id);
    this.settle();
  }

  private crash(): void {
    this.isStarting = false;
    for (const session of this.sessions.values())
      Object.assign(session, { isCommitted: false, isSuccess: false, isError: false });
    for (const table of this.tables.values()) table.format = undefined;
  }

  /** Ends the replay once it has no record, and forgets the tables that have no definition and that no DDL is about. */
  private settle(): void {
    if (this.replayed.length > 0) return;
    this.isStarting = false;
    const session = this.sessionOf(this.thread);
    session.isSuccess = session.isCommitted;
    const inUse = [...this.sessions.values()].flatMap(({ doing, left }) => [
      ...(doing === undefined ? [] : [doing.table]),
      ...left.map(({ table }) => table),
    ]);
    for (const [id, { isLeft }] of this.tables)
      if (!this.names.has(id) && !isLeft && !inUse.includes(id)) this.tables.delete(id);
  }

  private sessionOf(thread: Thread): Session {
    const session = this.sessions.get(thread);
    if (session === undefined) throw new Error(`no thread ${thread}`);
    return session;
  }

  private of(id: number): Table {
    const table = this.tables.get(id);
    if (table === undefined) throw new Error(`no table ${id}`);
    return table;
  }
}
