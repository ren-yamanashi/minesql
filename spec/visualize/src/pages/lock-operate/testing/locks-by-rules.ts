import { rules } from "../model-text";
import { type Name, NAMES } from "../scale";

// Which locks stand on which record by the rules, one entry for every record that a lock is on. Whether two of them
// wait for each other is read from the tables of the model, and nothing here is taken from the simulation.

export type Mode = "S" | "X";
export type Kind = "record" | "gap" | "next-key" | "insert-intention";
export type Asked = { owner: Name; key: number; mode: Mode; kind: Kind };
/** `group` is the lock that the records share. The times order the locks, and a waiting lock has no time of its grant. */
export type Held = Asked & { group: number; made: number; granted?: number };

/** Every key is under the end of the page. */
export const END = Infinity;

const NAME_OF: Record<Kind, string> = {
  record: "レコードロック",
  gap: "ギャップロック",
  "next-key": "ネクストキーロック",
  "insert-intention": "挿入意図ロック",
};

function valueOf(rule: string, ...key: string[]): string {
  const { rows } = rules[rule] as unknown as { rows: { key: string[]; value: string[] }[] };
  const row = rows.find((one) => one.key.join() === key.join());
  if (row === undefined) throw new Error(`no row of ${rule}: ${key.join()}`);
  return row.value[0];
}

/** By `same-transaction-no-conflict`, `mode-compatibility`, `supremum-request` and `wait-by-kind`. */
export function hasToWait(asked: Asked, held: Asked): boolean {
  if (asked.owner === held.owner || asked.key !== held.key) return false;
  if (valueOf("mode-compatibility", asked.mode, held.mode) === "両立する") return false;
  if (asked.key === END && asked.kind !== "insert-intention") return false;
  return valueOf("wait-by-kind", NAME_OF[asked.kind], NAME_OF[held.kind]) === "待つ";
}

/** By `stronger-lock-match`, `stronger-lock-kinds` and `stronger-lock-supremum`. */
function isEnough(held: Asked, asked: Asked): boolean {
  if (held.kind === "insert-intention" || (held.mode === "S" && asked.mode === "X")) return false;
  return asked.key === END || held.kind === "next-key" || held.kind === asked.kind;
}

/** The locks of the page, with the queues that they stand in. */
export class LocksByRules {
  held: Held[] = [];
  private time = 0;

  /** The granted locks on the record from the newest, and after them the waiting ones from the oldest. */
  queueOf(key: number): Held[] {
    const on = this.held.filter((lock) => lock.key === key);
    const granted = on.filter((lock) => lock.granted !== undefined).sort((one, other) => other.granted! - one.granted!);
    const waiting = on.filter((lock) => lock.granted === undefined).sort((one, other) => one.made - other.made);
    return [...granted, ...waiting];
  }

  /** The locks of the transaction, each with its records, in the order of their making. */
  groupsOf(owner: Name): Held[][] {
    const own = this.held.filter((lock) => lock.owner === owner);
    const groups = [...new Set(own.map(({ group }) => group))].map((id) => own.filter(({ group }) => group === id));
    return groups.sort(([one], [other]) => one.made - other.made);
  }

  private ownOn({ owner, key }: Asked): Held[] {
    return this.held.filter((lock) => lock.owner === owner && lock.key === key && lock.granted !== undefined);
  }

  /** By `lock-per-page`, the record joins the lock of the same mode and kind that was granted last. */
  add(asked: Asked): void {
    const same = this.held
      .filter(({ owner, mode, kind }) => owner === asked.owner && mode === asked.mode && kind === asked.kind)
      .filter(({ granted }) => granted !== undefined)
      .sort((one, other) => other.granted! - one.granted!)[0];
    if (this.held.some((lock) => lock.group === same?.group && lock.key === asked.key)) return;
    this.time += 1;
    const { group, made, granted } = same ?? { group: this.time, made: this.time, granted: this.time };
    this.held.push({ ...asked, group, made, granted });
  }

  private wait(asked: Asked): void {
    this.time += 1;
    this.held.push({ ...asked, group: this.time, made: this.time });
  }

  hasExplicitX(owner: Name, key: number): boolean {
    const asked: Asked = { owner, key, mode: "X", kind: "record" };
    return this.ownOn(asked).some((lock) => isEnough(lock, asked));
  }

  /** Whether a request changes nothing, sets a lock, or has to wait and for whom. */
  request(asked: Asked, isImplicitEnough = false): "had" | "set" | { target: Name } {
    // By the flow of the insertion, what the own locks protect does not matter to it
    const own = asked.kind === "insert-intention" ? [] : this.ownOn(asked);
    if (own.some((lock) => isEnough(lock, asked))) return "had";
    const record: Asked = { ...asked, kind: "record" };
    if (asked.kind === "next-key" && own.some((lock) => isEnough(lock, record))) {
      const gap: Asked = { ...asked, kind: "gap" };
      if (own.some((lock) => isEnough(lock, gap))) return "had";
      this.add(gap);
      return "set";
    }
    const blockers = this.queueOf(asked.key).filter((lock) => hasToWait(asked, lock));
    // By `overtake-waiting-x`
    const isOver = (lock: Held): boolean =>
      asked.mode === "X" &&
      (asked.kind === "record" || asked.kind === "next-key") &&
      lock.mode === "X" &&
      lock.granted === undefined &&
      own.some((mine) => hasToWait(lock, mine));
    const target = blockers.find((lock) => !isOver(lock));
    if (target !== undefined) {
      this.wait(asked);
      return { target: target.owner };
    }
    if (isImplicitEnough && blockers.length === 0) return "had";
    this.add(asked);
    return "set";
  }

  /** By `grant-compare-granted-only` and `grant-compare-order`: grants the lock, or says whom it waits for. */
  tryGrant(owner: Name, key: number): Name | undefined {
    const lock = this.held.find((one) => one.owner === owner && one.key === key && one.granted === undefined)!;
    const granted = this.queueOf(key).filter((one) => one.granted !== undefined);
    const conflict = granted.sort((one, other) => one.granted! - other.granted!).find((one) => hasToWait(lock, one));
    if (conflict !== undefined) return conflict.owner;
    this.time += 1;
    lock.granted = this.time;
    return undefined;
  }

  drop(isGone: (lock: Held) => boolean): void {
    this.held = this.held.filter((lock) => !isGone(lock));
  }

  /** Every queue with a lock in it, written out. */
  queues(): Record<string, string[]> {
    const keys = [...new Set(this.held.map(({ key }) => key))].sort((one, other) => one - other);
    return Object.fromEntries(keys.map((key) => [String(key), this.queueOf(key).map(textOf)]));
  }

  /** The records of every lock of every transaction. */
  objects(): Record<string, string[]> {
    const written = (owner: Name): string[] =>
      this.groupsOf(owner).map((group) => `${textOf(group[0])}: ${sorted(group.map(({ key }) => key))}`);
    return Object.fromEntries(NAMES.map((name) => [name, written(name)]));
  }
}

const sorted = (keys: number[]): string => keys.sort((one, other) => one - other).join(" ");

const textOf = ({ owner, mode, kind, granted }: Held): string =>
  `${owner} ${mode} ${kind}${granted === undefined ? " waiting" : ""}`;
