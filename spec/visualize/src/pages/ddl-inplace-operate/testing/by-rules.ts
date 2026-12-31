import { BLOCK, FIRST_ID, FIRST_ROWS, LIMIT, type Name, OLD_ID } from "../scale";
import type { Statement } from "../server";
import type { Operation } from "../simulate/run";
import { hasTwice, type Logged, REBUILDS, recordsOf, UNIQUE, type Version } from "./logged";
import { READERS, type Step, stepsOf } from "./steps";

type Rows = ReadonlyMap<number, Version>;
type Change = { record: Logged; key: number; now?: Version };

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
  /** How many records of the next block an index creation applied before one that it could not. */
  private partial = 0;
  /** The row that the rebuild could not put into the index on c. */
  private refused?: number;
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
    return REBUILDS.includes(this.statement);
  }

  private get isUnique(): boolean {
    return UNIQUE.includes(this.statement);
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
    if (this.state === "完了") return entriesOf(this.rows);
    if (this.isRebuild) {
      if (!this.isUnique || !this.isIndexLoaded || this.step === "終わり") return new Set();
      return entriesOf(new Map([...this.scanned].filter(([key]) => key !== this.refused)));
    }
    if (this.state !== "作成中" && this.state !== "中止") return new Set();
    if (this.step !== "書き出し" && this.step !== "適用" && this.state !== "中止") return new Set();
    return this.entriesAfter(this.applied * BLOCK + this.partial);
  }

  /** The entries of the scan with the first records of the row log: rule `apply-by-record`. */
  private entriesAfter(count: number): Set<string> {
    const entries = entriesOf(this.scanned);
    for (const { kind, c, id } of this.changes.slice(0, count).map(({ record }) => record)) {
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
  private isIndexLoaded = false;

  private change(key: number, now: Version | undefined): void {
    const old = this.rows.get(key);
    const rows = new Map(this.rows);
    if (now === undefined) rows.delete(key);
    else rows.set(key, now);
    this.rows = rows;
    if (!this.isLogging) return;
    for (const record of recordsOf(this.statement, key, old, now))
      if (!this.isOver) this.changes = [...this.changes, { record, key, now }];
  }

  /** Notes the transaction that is at work, which a rollback of an old version does not name. */
  private noteCreator(id: number, isInsertion: boolean): void {
    if (!this.isRebuild && this.step === "走査" && isInsertion) this.creators.push(id);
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
    if (this.step === (this.statement === "add column and unique index" ? "走査" : "一括ロード")) this.isLoaded = true;
    if (this.step === "一括ロード") this.isIndexLoaded = true;
    if (this.step === "コミット" && this.isRebuild) {
      if (!this.applyChanges(this.changes)) return;
      if (this.isUnique) this.state = "完了";
    }
    if (this.step === "適用") {
      if (this.isRebuild) this.applyToTable();
      else this.applyBlock();
      return;
    }
    this.next();
  }

  private applyBlock(): void {
    const from = this.applied * BLOCK;
    const block = this.isOver ? [] : this.changes.slice(from, from + BLOCK);
    // Rule `apply-duplicate-key`: the first record after which two entries have the same value
    const twice = block.findIndex((_, at) =>
      hasTwice([...this.entriesAfter(from + at + 1)].map((entry) => entry.split(",")[0])),
    );
    const isRefused = this.isUnique && twice >= 0;
    if (isRefused) this.partial = twice;
    if (!isRefused && !this.isOver && this.applied < this.blocks.file.length) {
      this.applied += 1;
      return;
    }
    this.hasFailed = this.isOver || isRefused;
    this.state = this.hasFailed ? "中止" : "完了";
    this.next();
  }

  /** A rebuild takes one block at a time too, and its row log is empty after the memory. */
  private applyToTable(): void {
    const isMemory = this.applied === this.blocks.file.length;
    const from = this.applied * BLOCK;
    if (!this.applyChanges(this.changes.slice(from, from + BLOCK))) return;
    this.applied = isMemory ? 0 : this.applied + 1;
    if (!isMemory) return;
    this.changes = [];
    this.next();
  }

  /** Applies the changes to the new table until one gives its index on c a value twice, which fails the DDL. */
  private applyChanges(changes: readonly Change[]): boolean {
    for (const { key, now } of changes) {
      const table = new Map(this.scanned);
      if (now === undefined) table.delete(key);
      else table.set(key, now);
      this.scanned = table;
      if (this.isUnique && hasTwice([...table.values()].map(({ value }) => value))) {
        this.refused = key;
        this.hasFailed = true;
        return false;
      }
    }
    return true;
  }
}
