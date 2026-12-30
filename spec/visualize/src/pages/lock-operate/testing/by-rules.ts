import { type Name, NAMES } from "../scale";
import type { Operation } from "../simulate/run";
import { type Asked, END, LocksByRules, type Mode } from "./locks-by-rules";
import { cyclesOf, roundOf, type Waiting } from "./waits-by-rules";

// What the rules expect of each operation: the records, the locks, who waits for whom, and the weights.

type Statement = Extract<Operation, { kind: "statement" }>["statement"];
type Search = { from: number; to: number; mode: Mode };
type Version = { by: number; isDeleted: boolean };

type Transaction = {
  id: number;
  isRepeatable: boolean;
  /** Every changed record as it was before, from the oldest change. */
  changes: { key: number; before?: Version }[];
  weight: number;
  isMarked: boolean;
  /** The statement that waits or goes on after a wait, with where it stopped and what it had read. */
  stopped?: { statement: Statement; key: number; read: number[] };
  waits?: { target: Name; key: number; since: number; number: number };
};

const FIRST = [10, 20, 30, 40];
const LIMIT = 50;

export class ByRules {
  records = new Map<number, Version>(FIRST.map((key) => [key, { by: 90, isDeleted: false }]));
  transactions = new Map<Name, Transaction>();
  locks = new LocksByRules();
  clock = 0;
  entered = 0;
  private begun = 0;

  private of(name: Name): Transaction {
    return this.transactions.get(name)!;
  }

  private from(key: number): number {
    return Math.min(END, ...[...this.records.keys()].filter((one) => one >= key));
  }

  /** By `implicit-clustered`. */
  private implicitOwner(key: number): Name | undefined {
    return NAMES.find((name) => this.transactions.get(name)?.id === this.records.get(key)?.by);
  }

  /** By `convert-implicit`, `convert-implicit-held` and `convert-implicit-clustered-modify`. */
  private convert(key: number): void {
    const owner = this.implicitOwner(key);
    if (owner === undefined || this.locks.hasExplicitX(owner, key)) return;
    this.locks.add({ owner, key, mode: "X", kind: "record" });
  }

  /** Asks for a lock, and stops the statement when it has to wait. Says whether the lock is new, or nothing. */
  private ask(asked: Asked, statement: Statement, read: number[] = [], isChange = false): "had" | "set" | undefined {
    if (asked.kind !== "insert-intention" && asked.key !== END) this.convert(asked.key);
    const answer = this.locks.request(asked, isChange);
    if (typeof answer === "string") return answer;
    const { owner, key } = asked;
    const one = this.of(owner);
    one.waits = { target: answer.target, key, since: this.clock, number: this.entered };
    one.stopped = { statement, key, read };
    this.entered += 1;
    return undefined;
  }

  /** By `read-lock-kind` and the rules of READ COMMITTED. Gives the records read, or nothing after a wait. */
  private search(owner: Name, statement: Statement, { from, to, mode }: Search, at: number, read: number[]) {
    const { isRepeatable } = this.of(owner);
    const take = (key: number, kind: Asked["kind"]) =>
      this.ask({ owner, key, mode, kind: isRepeatable ? kind : "record" }, statement, read);
    for (let key = this.from(at); ; key = this.from(key + 1)) {
      if (key === END) {
        if (isRepeatable) take(key, "next-key");
        return read;
      }
      const isDeleted = this.records.get(key)!.isDeleted;
      const isPast = key > to;
      if (isPast && from === to && !isRepeatable) return read;
      const isFirstOfRange = key === from && from !== to;
      const kind = isPast ? "gap" : isFirstOfRange || (from === to && !isDeleted) ? "record" : "next-key";
      const answer = take(key, kind);
      if (answer === undefined) return undefined;
      if (!isPast && !isDeleted) read.push(key);
      else if (!isRepeatable && answer === "set") {
        // By `rc-keep-waited`, a lock from a wait stays, which the search after the wait finds already there
        this.locks.clear(key, (lock) => lock.owner === owner && lock.mode === mode && lock.kind === "record");
      }
      if (isPast || from === to || (key === to && isRepeatable)) return read;
    }
  }

  private write(owner: Name, key: number, isDeleted: boolean): void {
    const one = this.of(owner);
    one.changes.push({ key, before: this.records.get(key) });
    this.records.set(key, { by: one.id, isDeleted });
  }

  /** By `duplicate-check`, `kind-conflict` and `inherit-on-insert`. */
  private insert(owner: Name, statement: Statement, key: number): void {
    const one = this.of(owner);
    const old = this.records.get(key);
    if (old !== undefined) {
      one.isMarked = true;
      if (this.ask({ owner, key, mode: "S", kind: "record" }, statement) === undefined) return;
      if (old.isDeleted) {
        if (this.ask({ owner, key, mode: "X", kind: "record" }, statement, [], true) === undefined) return;
        this.write(owner, key, false);
      }
      one.isMarked = false;
      return;
    }
    const next = this.from(key);
    const asked: Asked = { owner, key: next, mode: "X", kind: "insert-intention" };
    // An insertion that does not wait leaves no lock
    if (this.ask(asked, statement, [], true) === undefined) return;
    this.write(owner, key, false);
    // By `inherit-order`, from the head of the queue
    for (const lock of this.locks.queueOf(next)) {
      if (lock.kind !== "gap" && lock.kind !== "next-key") continue;
      this.locks.add({ owner: lock.owner, key, mode: lock.mode, kind: "gap" });
    }
    one.isMarked = false;
  }

  private runStatement(owner: Name, statement: Statement, stopped?: Transaction["stopped"]): void {
    if (statement.kind === "insert") return this.insert(owner, statement, statement.key);
    const isRead = statement.kind === "read";
    const wanted: Search = isRead ? statement : { from: statement.key, to: statement.key, mode: "X" };
    const read = this.search(owner, statement, wanted, stopped?.key ?? wanted.from, [...(stopped?.read ?? [])]);
    if (isRead || read === undefined || read.length === 0) return;
    this.ask({ owner, key: statement.key, mode: "X", kind: "record" }, statement, [], true);
    this.write(owner, statement.key, statement.kind === "delete");
  }

  /**
   * By `inherit-on-remove`, `inherit-on-remove-kinds`, `inherit-order`, `read-committed-inherit` and
   * `wait-ends-on-remove`.
   */
  private remove(key: number): void {
    this.records.delete(key);
    const next = this.from(key);
    for (const { owner, mode, kind } of this.locks.queueOf(key)) {
      const { isRepeatable, isMarked } = this.of(owner);
      if (kind !== "insert-intention" && (isRepeatable || isMarked)) {
        this.locks.add({ owner, key: next, mode, kind: "gap" });
      }
    }
    for (const one of this.transactions.values()) if (one.waits?.key === key) one.waits = undefined;
    this.locks.clear(key);
  }

  /** By the flow of the grant: who waited for the transaction is tried from the heaviest. */
  private grant(key: number, from: Name): void {
    const weightOf = (name: Name): number => Math.max(1, this.of(name).weight);
    const waiting = this.locks.queueOf(key).filter(({ isWaiting }) => isWaiting);
    const names = waiting.map(({ owner }) => owner).filter((name) => this.of(name).waits!.target === from);
    for (const name of names.sort((one, other) => weightOf(other) - weightOf(one))) {
      const target = this.locks.tryGrant(name, key);
      if (target === undefined) this.of(name).waits = undefined;
      else this.of(name).waits!.target = target;
    }
  }

  /** By `release-at-end`, from the lock that was made last. */
  private end(name: Name): void {
    this.transactions.delete(name);
    for (const lock of this.locks.ofOwner(name).reverse()) {
      this.locks.release(lock);
      for (const key of lock.keys) this.grant(key, name);
    }
  }

  private rollBack(name: Name): void {
    for (const { key, before } of [...this.of(name).changes].reverse()) {
      if (before === undefined) this.remove(key);
      else this.records.set(key, before);
    }
    this.end(name);
  }

  /** By `cancel-waiting`. */
  private cancel(name: Name): void {
    const { key } = this.of(name).waits!;
    this.locks.clear(key, (lock) => lock.owner === name && lock.isWaiting);
    this.of(name).waits = undefined;
    this.grant(key, name);
  }

  /** By `victim`: the undo log records not undone and the locks, the waiting one and those without a record too. */
  private sumOf(name: Name): number {
    return this.of(name).changes.length + this.locks.ofOwner(name).length;
  }

  /** The transactions that wait in a cycle, as the state stands. */
  cycles(): Name[][] {
    return cyclesOf(this.waits());
  }

  private waits(): Map<Name, Waiting> {
    const names = NAMES.filter((name) => this.transactions.get(name)?.waits !== undefined);
    return new Map(names.map((name) => [name, { ...this.of(name).waits!, sum: this.sumOf(name) }]));
  }

  private round(): void {
    this.clock += 1;
    const inOrder = [...this.waits()].sort(([, one], [, other]) => one.number - other.number);
    for (const [name] of inOrder) {
      const one = this.of(name);
      if (one.waits === undefined || this.clock - one.waits.since <= LIMIT) continue;
      this.cancel(name);
      Object.assign(one, { stopped: undefined, isMarked: false });
    }
    const { weights, victims } = roundOf(this.waits(), this.entered);
    for (const [name, weight] of weights) this.of(name).weight = weight;
    for (const victim of victims) this.cancel(victim);
    for (const victim of victims) this.rollBack(victim);
  }

  apply(operation: Operation): void {
    if (operation.kind === "round") return this.round();
    if (operation.kind === "purge") return this.remove(operation.key);
    if (operation.kind === "advance") {
      const since = [...this.transactions.values()].flatMap(({ waits }) => (waits === undefined ? [] : [waits.since]));
      this.clock = Math.min(...since) + LIMIT;
      return;
    }
    const { by } = operation;
    if (operation.kind === "commit") return this.end(by);
    if (operation.kind === "rollback") return this.rollBack(by);
    if (operation.kind === "begin") {
      const isRepeatable = operation.level === "REPEATABLE READ";
      this.transactions.set(by, { id: 101 + this.begun, isRepeatable, changes: [], weight: 0, isMarked: false });
      this.begun += 1;
      return;
    }
    if (operation.kind === "statement") return this.runStatement(by, operation.statement);
    const { stopped } = this.of(by);
    this.of(by).stopped = undefined;
    this.runStatement(by, stopped!.statement, stopped);
  }
}
