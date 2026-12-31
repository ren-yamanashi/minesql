import { BLOCK, FIRST_ID, FIRST_ROWS, LIMIT, type Name, OLD_ID } from "../scale";
import type { Statement } from "../server";
import type { Operation } from "../simulate/run";

export type Version = { value: number; by: number };
type Rows = ReadonlyMap<number, Version>;
/** What a record of the row log says, by the columns of the row, and by those of the old primary key. */
export type Logged = { kind: string; id: number; c?: number; by?: number; old?: { c: number; by: number } };
type Change = { record: Logged; key: number; now?: Version };

const STEPS = ["準備", "走査", "並べ替え", "一括ロード", "書き出し", "適用", "コミット", "終わり"] as const;
type Step = (typeof STEPS)[number];
/** Rule `keep-scan-order`: the rebuild that keeps the primary key neither collects the entries nor sorts them. */
const stepsOf = (statement: Statement): readonly Step[] =>
  statement === "add column" ? STEPS.filter((step) => step !== "走査" && step !== "並べ替え") : STEPS;
/** The steps at which a rebuild looks at its row log. */
const READERS: readonly Step[] = ["走査", "並べ替え", "一括ロード", "適用", "コミット"];

const entriesOf = (rows: Rows): Set<string> => new Set([...rows].map(([key, { value }]) => `(${value}, ${key})`));

/**
 * The rows, and what the rules of the model call for of the index or the new table, and of the row log. It keeps every
 * record since the row log was last empty, and finds the blocks, the limit and the contents by counting them.
 */
export class ByRules {
  /** The rows that are not deleted, by their ids. */
  rows: Rows = new Map(FIRST_ROWS.map(([key, value]) => [key, { value, by: OLD_ID }]));
  /** The rows before each change of the open transactions, by the changed key. */
  readonly open = new Map<Name, { id: number; changes: { key: number; old?: Version }[] }>();
  step: Step = "準備";
  /** The state of the index that an index creation makes. */
  state?: "完了" | "作成中" | "中止" | "中止して削除済み";
  hasFailed = false;
  private scanned: Rows = new Map();
  private changes: Change[] = [];
  private applied = 0;
  private nextId = FIRST_ID;
  private ddlId = 0;
  /** The transactions that wrote an insertion to the row log of the index before the scan ended. */
  private creators: number[] = [];
  /** The transactions that had ended when R made its Read View. */
  private known?: ReadonlySet<number>;
  private isIndexThere = false;
  /** Whether the last read of the table could use its index. */
  canRead?: boolean;

  constructor(readonly statement: Statement) {}

  apply(operation: Operation): void {
    switch (operation.kind) {
      case "advance":
        return this.advance();
      case "open view":
        this.known = this.ended;
        return;
      case "read table":
        this.known ??= this.ended;
        this.canRead = this.judge(this.known);
        return;
      case "end reader":
        this.known = undefined;
        return;
      case "commit":
      case "roll back": {
        const undone = operation.kind === "commit" ? [] : (this.open.get(operation.by)?.changes ?? []).toReversed();
        for (const { key, old } of undone) {
          this.change(key, old);
          this.noteCreator(this.open.get(operation.by)?.id ?? 0, old !== undefined);
        }
        this.open.delete(operation.by);
        return;
      }
      default: {
        const { by, key } = operation;
        const { id, changes } = this.open.get(by) ?? { id: this.nextId++, changes: [] };
        this.open.set(by, { id, changes: [...changes, { key, old: this.rows.get(key) }] });
        this.change(key, operation.kind === "delete" ? undefined : { value: operation.value, by: id });
        this.noteCreator(id, operation.kind !== "delete");
      }
    }
  }

  get isRebuild(): boolean {
    return this.statement !== "add index";
  }

  /** The IDs of the open transactions, that of the DDL with them. */
  get openIds(): number[] {
    const isDdlOpen = this.step !== "準備" && this.step !== "終わり";
    return [...(isDdlOpen ? [this.ddlId] : []), ...[...this.open.values()].map(({ id }) => id)];
  }

  private get ended(): ReadonlySet<number> {
    const all = Array.from({ length: this.nextId }, (_, id) => id);
    return new Set(all.filter((id) => !this.openIds.includes(id)));
  }

  /** Rule `usable-index`: the state is complete and no mark is there whenever the definition has the index. */
  private judge(known: ReadonlySet<number>): boolean {
    if (this.hasFailed) return true;
    return known.has(this.isIndexThere ? Math.max(this.ddlId, ...this.creators) : this.ddlId);
  }

  /** Whether a change goes to the row log: rules `write-by-index-state` and `row-log-of-rebuild`. */
  get isLogging(): boolean {
    if (this.isRebuild) return this.step !== "準備" && this.step !== "終わり";
    return this.state === "作成中";
  }

  /** Rule `row-log-limit`: whether a block has filled that the temporary file has no room for. */
  get isOver(): boolean {
    return Math.floor(this.changes.length / BLOCK) >= LIMIT;
  }

  /** Rule `spill-row-log`: the records in the file, and those in the memory. */
  get blocks(): { file: Logged[][]; memory: Logged[] } {
    const all = Array.from({ length: Math.ceil(this.changes.length / BLOCK) }, (_, at) =>
      this.changes.slice(at * BLOCK, (at + 1) * BLOCK).map(({ record }) => record),
    );
    if (this.isOver) return { file: all.slice(0, LIMIT - 1), memory: [] };
    const full = Math.floor(this.changes.length / BLOCK);
    return { file: all.slice(0, full), memory: all[full] ?? [] };
  }

  /** The entries without a delete mark. Until the row log is applied they are those of the scan and the applied blocks. */
  get entries(): Set<string> {
    if (this.isRebuild) return new Set();
    if (this.state === "完了") return entriesOf(this.rows);
    if (this.state !== "作成中" && this.state !== "中止") return new Set();
    if (this.step !== "書き出し" && this.step !== "適用" && this.state !== "中止") return new Set();
    const entries = entriesOf(this.scanned);
    for (const { kind, c, id } of this.changes.slice(0, this.applied * BLOCK).map(({ record }) => record)) {
      if (kind === "挿入") entries.add(`(${c}, ${id})`);
      else entries.delete(`(${c}, ${id})`);
    }
    return entries;
  }

  /** The rows of the new table, by their ids: those of the scan, with the newest applied version of each. */
  get table(): Rows | undefined {
    if (!this.isRebuild || this.step === "準備" || this.step === "終わり") return undefined;
    return new Map(this.isLoaded ? this.scanned : []);
  }

  private isLoaded = false;

  private change(key: number, now: Version | undefined): void {
    const old = this.rows.get(key);
    const rows = new Map(this.rows);
    if (now === undefined) rows.delete(key);
    else rows.set(key, now);
    this.rows = rows;
    if (!this.isLogging) return;
    for (const record of this.recordsOf(key, old, now))
      if (!this.isOver) this.changes = [...this.changes, { record, key, now }];
  }

  /** Notes the transaction that is at work, which a rollback of an old version does not name. */
  private noteCreator(id: number, isInsertion: boolean): void {
    if (!this.isRebuild && this.step === "走査" && isInsertion) this.creators.push(id);
  }

  /** Rules `row-log-records` and `old-primary-key`. */
  private recordsOf(id: number, old: Version | undefined, now: Version | undefined): Logged[] {
    if (!this.isRebuild) {
      const deleted = old === undefined ? [] : [{ kind: "削除", id, c: old.value }];
      return now === undefined ? deleted : [...deleted, { kind: "挿入", id, c: now.value }];
    }
    const before = old !== undefined && this.statement === "change primary key" && { c: old.value, by: old.by };
    if (now === undefined) return [{ kind: "削除 (作り直し)", id, by: old?.by, ...(before && { c: before.c }) }];
    const row = { id, c: now.value, by: now.by };
    if (old === undefined) return [{ kind: "挿入 (作り直し)", ...row }];
    return [{ kind: "更新 (作り直し)", ...row, ...(before && { old: before }) }];
  }

  private next(): void {
    const steps = stepsOf(this.statement);
    this.step = steps[steps.indexOf(this.step) + 1];
  }

  private advance(): void {
    if (this.hasFailed) {
      if (!this.isRebuild) this.state = "中止して削除済み";
      this.step = "終わり";
      return;
    }
    if (this.isRebuild && this.isOver && READERS.includes(this.step)) {
      this.hasFailed = true;
      return;
    }
    if (this.step === "準備") {
      this.ddlId = this.nextId++;
      this.isIndexThere = !this.isRebuild;
      if (!this.isRebuild) this.state = "作成中";
      this.scanned = this.rows;
    }
    if (this.step === "一括ロード") this.isLoaded = true;
    if (this.step === "適用") {
      if (this.isRebuild) this.applyToTable();
      else this.applyBlock();
      return;
    }
    this.next();
  }

  private applyBlock(): void {
    if (!this.isOver && this.applied < this.blocks.file.length) {
      this.applied += 1;
      return;
    }
    this.hasFailed = this.isOver;
    this.state = this.isOver ? "中止" : "完了";
    this.next();
  }

  /** A rebuild takes one block at a time too, and its row log is empty after the memory. */
  private applyToTable(): void {
    const isMemory = this.applied === this.blocks.file.length;
    const from = this.applied * BLOCK;
    const table = new Map(this.scanned);
    for (const { key, now } of this.changes.slice(from, from + BLOCK)) {
      if (now === undefined) table.delete(key);
      else table.set(key, now);
    }
    this.scanned = table;
    this.applied = isMemory ? 0 : this.applied + 1;
    if (!isMemory) return;
    this.changes = [];
    this.next();
  }
}
