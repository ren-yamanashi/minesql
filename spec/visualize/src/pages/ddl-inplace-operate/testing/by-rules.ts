import { BLOCK, FIRST_ROWS, LIMIT, type Name } from "../scale";
import type { Operation } from "../simulate/run";

type Rows = ReadonlyMap<number, number>;
type Logged = { kind: "挿入" | "削除"; value: number; key: number };
const STEPS = ["準備", "走査", "並べ替え", "一括ロード", "書き出し", "適用", "コミット", "終わり"] as const;

const entriesOf = (rows: Rows): Set<string> => new Set([...rows].map(([key, value]) => `(${value}, ${key})`));

/**
 * The rows, and what the rules of the model call for of the index and the row log. It keeps every record of the row
 * log since the preparation, and finds the blocks, the limit and the entries by counting them.
 */
export class ByRules {
  /** The values of the rows that are not deleted, by their primary keys. */
  rows: Rows = new Map(FIRST_ROWS);
  /** The rows before each change of the open transactions, by the changed key. */
  readonly open = new Map<Name, { key: number; value?: number }[]>();
  step: (typeof STEPS)[number] = "準備";
  state?: "完了" | "作成中" | "中止" | "中止して削除済み";
  private scanned: Rows = new Map();
  logged: Logged[] = [];
  private applied = 0;

  apply(operation: Operation): void {
    switch (operation.kind) {
      case "advance":
        return this.advance();
      case "commit":
      case "roll back": {
        const undone = operation.kind === "commit" ? [] : (this.open.get(operation.by) ?? []).toReversed();
        for (const { key, value } of undone) this.change(key, value);
        this.open.delete(operation.by);
        return;
      }
      default: {
        const { by, key } = operation;
        this.open.set(by, [...(this.open.get(by) ?? []), { key, value: this.rows.get(key) }]);
        this.change(key, operation.kind === "delete" ? undefined : operation.value);
      }
    }
  }

  /** Rule `row-log-limit`: whether a block has filled that the temporary file has no room for. */
  get isOver(): boolean {
    return Math.floor(this.logged.length / BLOCK) >= LIMIT;
  }

  /** Rule `spill-row-log`: the records in the file, and those in the memory. */
  get blocks(): { file: Logged[][]; memory: Logged[] } {
    const all = Array.from({ length: Math.ceil(this.logged.length / BLOCK) }, (_, at) =>
      this.logged.slice(at * BLOCK, (at + 1) * BLOCK),
    );
    if (this.isOver) return { file: all.slice(0, LIMIT - 1), memory: [] };
    const full = Math.floor(this.logged.length / BLOCK);
    return { file: all.slice(0, full), memory: all[full] ?? [] };
  }

  /** The entries without a delete mark. Until the row log is applied they are those of the scan and the applied blocks. */
  get entries(): Set<string> {
    if (this.state === "完了") return entriesOf(this.rows);
    if (this.state !== "作成中" && this.state !== "中止") return new Set();
    if (this.step !== "書き出し" && this.step !== "適用" && this.state !== "中止") return new Set();
    const entries = entriesOf(this.scanned);
    for (const { kind, value, key } of this.logged.slice(0, this.applied * BLOCK)) {
      if (kind === "挿入") entries.add(`(${value}, ${key})`);
      else entries.delete(`(${value}, ${key})`);
    }
    return entries;
  }

  private change(key: number, value: number | undefined): void {
    const old = this.rows.get(key);
    const rows = new Map(this.rows);
    if (value === undefined) rows.delete(key);
    else rows.set(key, value);
    this.rows = rows;
    // Rule `write-by-index-state`: only an index that is being made takes the change into the row log
    if (this.state !== "作成中") return;
    if (old !== undefined) this.log({ kind: "削除", value: old, key });
    if (value !== undefined) this.log({ kind: "挿入", value, key });
  }

  private log(record: Logged): void {
    if (!this.isOver) this.logged = [...this.logged, record];
  }

  private advance(): void {
    if (this.step === "準備") {
      this.state = "作成中";
      this.scanned = this.rows;
    }
    if (this.step === "適用") {
      this.applyBlock();
      return;
    }
    if (this.state === "中止") {
      this.state = "中止して削除済み";
      this.step = "終わり";
      return;
    }
    this.step = STEPS[STEPS.indexOf(this.step) + 1];
  }

  private applyBlock(): void {
    if (!this.isOver && this.applied < this.blocks.file.length) {
      this.applied += 1;
      return;
    }
    this.state = this.isOver ? "中止" : "完了";
    this.step = "コミット";
  }
}
