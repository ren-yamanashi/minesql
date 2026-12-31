import type { Name } from "../scale";
import type { Mode } from "../server";

type Request = { name: Name; row: number; mode: Mode };

const conflicts = (one: Request, other: Request): boolean =>
  one.name !== other.name && one.row === other.row && (one.mode === "X" || other.mode === "X");

/** The record locks of every transaction as one list, with the requests that wait behind them. */
export class LocksByRules {
  held: Request[] = [];
  waiting: Request[] = [];
  /** The requests whose wait has ended, while their statement has not gone on. */
  granted: Name[] = [];
  gaps: { name: Name; row: number }[] = [];

  /** Whether the transaction has the lock at once. */
  ask(name: Name, row: number, mode: Mode): boolean {
    const asked: Request = { name, row, mode };
    if (this.held.some((one) => one.name === name && one.row === row && (one.mode === "X" || mode === "S")))
      return true;
    const own = this.held.filter((one) => one.name === name);
    // A request goes before a waiting X that a lock of its own transaction keeps waiting
    const ahead = this.waiting.filter((one) => !(one.mode === "X" && own.some((lock) => conflicts(lock, one))));
    const isStopped = [...this.held, ...ahead].some((one) => conflicts(asked, one));
    (isStopped ? this.waiting : this.held).push(asked);
    return !isStopped;
  }

  goOn(name: Name): void {
    this.granted = this.granted.filter((one) => one !== name);
  }

  keepGap(name: Name, row: number): void {
    this.gaps.push({ name, row });
  }

  release(name: Name): void {
    this.held = this.held.filter((one) => one.name !== name);
    this.gaps = this.gaps.filter((one) => one.name !== name);
    this.grant();
  }

  /** The request stops waiting, and the ones that it alone kept waiting are granted. */
  leave(name: Name): void {
    this.waiting = this.waiting.filter((one) => one.name !== name);
    this.grant();
  }

  private grant(): void {
    for (const asked of [...this.waiting]) {
      if (this.held.some((one) => conflicts(asked, one))) continue;
      this.held.push(asked);
      this.waiting.splice(this.waiting.indexOf(asked), 1);
      this.granted.push(asked.name);
    }
  }

  /** The locks of the transaction, without the implicit ones. */
  of(name: Name): string[] {
    return [
      ...this.held.filter((one) => one.name === name).map(({ row, mode }) => `${row} ${mode}`),
      ...this.gaps.filter((one) => one.name === name).map(({ row }) => `${row} gap`),
    ].sort();
  }
}
