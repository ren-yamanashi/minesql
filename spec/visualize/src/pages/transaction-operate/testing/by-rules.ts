import { flows, rules } from "../model-text";
import { FIRST_VALUE, type Name, ROWS } from "../scale";
import type { Begin, ReadView, Statement } from "../server";
import type { Operation } from "../simulate/run";
import { LocksByRules } from "./locks-by-rules";

/** A transaction by what has happened to it. The lists follow from its ID, its number and the steps it has done. */
export type Known = {
  name: Name;
  isInBegin: boolean;
  id: number;
  number?: number;
  changes: { no: number; kind: "insert" | "update"; row: number }[];
  /** The kinds of the undo logs that it has got, which an undone change leaves. */
  logs: Set<"insert" | "update">;
  savepoint: number;
  view?: ReadView;
  /** The transactions that were committed when it made its Read View. */
  committed?: Set<Known>;
  open?: Statement;
  /** The texts of the steps of the end, as the model has them, and how many are done. */
  end?: { steps: string[]; done: number };
};

/** The steps of the flow of the commit, in the order in which the model has them. */
function flowSteps(): string[] {
  const { steps } = flows.commit;
  const texts: string[] = [];
  let at: string | undefined = "write-undo-state";
  while (at !== undefined) {
    texts.push(steps[at].text ?? "");
    at = steps[at].next;
  }
  return texts;
}

const UNWRITTEN = (rules["commit-without-write-order"] as unknown as { rows: { when: string[]; then: string[] }[] })
  .rows;
export const LEAVE_IDS = "ID の配列から外";
export const LEAVE_TABLE = "ID から引く表";
export const RELEASE = "行ロックを";
const CLOSE_VIEW = "Read View を閉じ";
const LAST = "未開始に戻";

/** The transactions, the lists and the rows that the rules of the model call for after each operation. */
export class ByRules {
  /** Every transaction that has started, the ended ones among them. */
  readonly all: Known[] = [];
  readonly begun = new Set<Name>();
  /** The BEGIN of a session whose transaction in progress is being committed first. */
  private readonly waiting = new Map<Name, Begin>();
  readonly locks = new LocksByRules();
  /** The changes of the rows that nothing has undone, from the oldest. */
  written: { row: number; id: number; owner: Known }[] = [];
  given = 0;
  page?: number;
  limit = FIRST_VALUE;
  inserted = 0;

  get counter(): number {
    return FIRST_VALUE + this.given;
  }

  of(name: Name): Known | undefined {
    const last = this.all.findLast((one) => one.name === name);
    return last?.end !== undefined && last.end.done === last.end.steps.length ? undefined : last;
  }

  hasDone({ end }: Known, step: string): boolean {
    return end?.steps.slice(0, end.done).some((text) => text.includes(step)) ?? false;
  }

  /** The transactions with an ID that have not left the array. */
  ids(): number[] {
    const inside = this.all.filter((one) => one.id > 0 && !this.hasDone(one, LEAVE_IDS));
    return inside.map(({ id }) => id).sort((one, other) => one - other);
  }

  table(): Known[] {
    const inside = this.all.filter((one) => one.id > 0 && !this.hasDone(one, LEAVE_TABLE));
    return inside.sort((one, other) => one.id - other.id);
  }

  numbers(): Known[] {
    const inside = this.all.filter((one) => one.number !== undefined && !this.hasDone(one, LEAVE_TABLE));
    return inside.sort((one, other) => one.number! - other.number!);
  }

  rows(): Record<number, { value: number; by: number }> {
    return Object.fromEntries(
      ROWS.map((row) => {
        const changes = this.written.filter((one) => one.row === row);
        return [row, { value: row * 10 + changes.length, by: changes.at(-1)?.id ?? FIRST_VALUE - 1 }];
      }),
    );
  }

  /** The version that a read without a lock returns: the newest that was committed when the Read View was made, or its own. */
  seenBy(one: Known, row: number): { value: number; by: number } {
    const changes = this.written.filter((change) => change.row === row);
    const at = changes.findLastIndex(({ owner }) => owner === one || one.committed?.has(owner));
    return { value: row * 10 + at + 1, by: changes[at]?.id ?? FIRST_VALUE - 1 };
  }

  apply(operation: Operation): void {
    const { by } = operation;
    const had = this.numbers().length;
    if (operation.kind === "begin" || operation.kind === "begin-with-snapshot") this.receive(by, operation.kind);
    if (operation.kind === "statement") this.begin(by, operation.statement);
    if (operation.kind === "continue") this.work(this.of(by)!);
    if (operation.kind === "end-statement") this.endStatement(this.of(by)!);
    if (operation.kind === "timeout") this.locks.leave(by);
    if (operation.kind === "undo-statement" || operation.kind === "timeout") this.undoStatement(this.of(by)!);
    if (operation.kind === "disconnect") this.undoStatement(this.of(by)!, true);
    if (operation.kind === "commit" || operation.kind === "rollback") this.step(this.of(by)!, operation.kind);
    const numbers = this.numbers().map(({ number }) => number!);
    if (numbers.length > 0) this.limit = Math.min(...numbers);
    else if (had > 0) this.limit = this.counter;
  }

  private take(): number {
    const value = this.counter;
    this.given += 1;
    if (value % 256 === 0) this.page = value + 1;
    return value;
  }

  /** `begin-commits-previous` has the transaction in progress committed first, and the BEGIN waits for its last step. */
  private receive(name: Name, kind: Begin): void {
    const one = this.of(name);
    if (one === undefined) {
      this.enter(name, kind);
      return;
    }
    one.end = { steps: this.stepsOf(one, "commit"), done: 0 };
    this.waiting.set(name, kind);
  }

  /** `consistent-snapshot` has the transaction start with its Read View, and `begin-does-not-start` not start. */
  private enter(name: Name, kind: Begin): void {
    this.begun.add(name);
    if (kind === "begin-with-snapshot") this.see(this.start(name));
  }

  private start(name: Name): Known {
    const one: Known = { name, isInBegin: this.begun.has(name), id: 0, changes: [], logs: new Set(), savepoint: 0 };
    this.all.push(one);
    return one;
  }

  /** The Read View is made once, and sees what was committed at that time. */
  private see(one: Known): void {
    one.committed ??= new Set(this.all.filter((other) => this.hasDone(other, LEAVE_IDS)));
    one.view ??= {
      creator: one.id,
      active: this.ids().filter((id) => id !== one.id),
      hiddenFrom: this.counter,
      numberLimit: this.limit,
    };
  }

  private begin(name: Name, statement: Statement): void {
    const one = this.of(name) ?? this.start(name);
    one.open = statement;
    const mode = statement.kind === "read" ? statement.mode : "X";
    if (mode === "X" && one.id === 0) {
      one.id = this.take();
      if (one.view !== undefined) one.view.creator = one.id;
    }
    if (mode === undefined) this.see(one);
    else if (statement.kind === "insert" || this.locks.ask(name, statement.row, mode)) this.work(one);
  }

  private work(one: Known): void {
    this.locks.goOn(one.name);
    const { kind, row } = one.open!;
    if (kind === "read") return;
    one.changes.push({ no: one.changes.length, kind, row });
    one.logs.add(kind);
    if (kind === "update") this.written.push({ row, id: one.id, owner: one });
    else this.inserted += 1;
  }

  private endStatement(one: Known): void {
    one.open = undefined;
    if (one.isInBegin) one.savepoint = one.changes.length;
    else one.end = { steps: this.stepsOf(one, "commit"), done: 0 };
  }

  private undoStatement(one: Known, isWhole = !one.isInBegin): void {
    if (isWhole) {
      one.open = undefined;
      one.end = { steps: this.stepsOf(one, "rollback"), done: 0 };
      return;
    }
    // The record is gone, and the lock that its implicit lock became protects its gap
    for (const { kind, row } of one.changes.slice(one.savepoint))
      if (kind === "insert") this.locks.keepGap(one.name, row);
    this.undo(one, one.savepoint);
    one.open = undefined;
  }

  private undo(one: Known, from: number): void {
    for (const { kind, row } of one.changes.splice(from).toReversed()) {
      if (kind === "insert") continue;
      this.written.splice(
        this.written.findLastIndex((change) => change.owner === one && change.row === row),
        1,
      );
    }
  }

  private stepsOf({ logs, id, isInBegin, view, changes }: Known, kind: "commit" | "rollback"): string[] {
    const isSwitched = id > 0 ? "yes" : "no";
    const isAutocommit = !isInBegin && view !== undefined ? "yes" : "no";
    const row = UNWRITTEN.find(({ when }) => when[0] === isSwitched && when[1] === isAutocommit);
    const steps = logs.size > 0 ? flowSteps() : [...row!.then];
    if (kind === "commit") return steps;
    // The redo log is synchronized before the state goes back, as `whole-rollback-sync` has it
    if (logs.size > 0) steps.push(...steps.splice(-2).toReversed());
    return [`${changes.length} 件を戻す`, ...steps];
  }

  private step(one: Known, kind: "commit" | "rollback"): void {
    one.end ??= { steps: this.stepsOf(one, kind), done: 0 };
    one.open = undefined;
    const step = one.end.steps[one.end.done];
    if (step.endsWith("件を戻す")) this.undo(one, 0);
    if (step.includes("undo ログの状態") && one.logs.has("update")) one.number = this.take();
    one.end.done += 1;
    if (step.includes(CLOSE_VIEW)) one.view = undefined;
    if (step.includes(RELEASE)) this.locks.release(one.name);
    if (step.includes(LAST)) this.begun.delete(one.name);
    const begin = this.waiting.get(one.name);
    if (one.end.done < one.end.steps.length || begin === undefined) return;
    this.waiting.delete(one.name);
    this.enter(one.name, begin);
  }

  /** The state that the rules give the transaction of the session. */
  state(name: Name): string {
    const one = this.all.findLast((known) => known.name === name);
    if (one === undefined || this.hasDone(one, LAST)) return "not-started";
    const isWritten = one.logs.size > 0;
    if (isWritten) return this.hasDone(one, LEAVE_IDS) ? "committed" : "active";
    // `release-after-committed` has it committed before the release, and `committed-state` after the array
    const from = one.id > 0 ? CLOSE_VIEW : RELEASE;
    return this.hasDone(one, from) ? "committed" : "active";
  }
}
