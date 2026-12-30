import { rules } from "../model-text";
import { type Name, NAMES } from "../scale";

// Which locks the page has by the rules, each with the records whose bits are set. Whether two of them wait for each
// other is read from the tables of the model, and nothing here is taken from the simulation.

export type Mode = "S" | "X";
export type Kind = "record" | "gap" | "next-key" | "insert-intention";
export type Asked = { owner: Name; key: number; mode: Mode; kind: Kind };
/**
 * One lock with its records, which can be none by `victim`. `made` orders the locks of a transaction, and `place` those
 * of the page from the head of the queues.
 */
export type Held = Omit<Asked, "key"> & { keys: Set<number>; made: number; place: number; isWaiting: boolean };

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
export function hasToWait(asked: Asked, held: Omit<Asked, "key">): boolean {
  if (asked.owner === held.owner) return false;
  if (valueOf("mode-compatibility", asked.mode, held.mode) === "両立する") return false;
  if (asked.key === END && asked.kind !== "insert-intention") return false;
  return valueOf("wait-by-kind", NAME_OF[asked.kind], NAME_OF[held.kind]) === "待つ";
}

/** By `stronger-lock-match`, `stronger-lock-kinds` and `stronger-lock-supremum`. */
function isEnough(held: Omit<Asked, "key">, asked: Asked): boolean {
  if (held.kind === "insert-intention" || (held.mode === "S" && asked.mode === "X")) return false;
  return asked.key === END || held.kind === "next-key" || held.kind === asked.kind;
}

/** The locks of the page, with the queues that they stand in. */
export class LocksByRules {
  held: Held[] = [];
  private time = 0;

  private inOrder(): Held[] {
    return this.held.toSorted((one, other) => one.place - other.place);
  }

  /** The locks on the record from the head. */
  queueOf(key: number): Held[] {
    return this.inOrder().filter(({ keys }) => keys.has(key));
  }

  /** The locks of the transaction, those without a record among them, in the order of their making. */
  ofOwner(owner: Name): Held[] {
    return this.held.filter((lock) => lock.owner === owner).sort((one, other) => one.made - other.made);
  }

  private ownOn({ owner, key }: Asked): Held[] {
    return this.held.filter((lock) => lock.owner === owner && lock.keys.has(key) && !lock.isWaiting);
  }

  /**
   * By `lock-per-page`, the record joins the first lock of the same mode and kind, one that has no record left too. By
   * `supremum-next-key`, the end of the page has no gap lock. By `queue-place`, a new lock that is granted goes to the
   * head, and by `queue-place-reused`, so does one without a record that a waiting lock stands before.
   */
  add({ owner, key, mode, kind: asked }: Asked): void {
    const kind = key === END && asked === "gap" ? "next-key" : asked;
    const all = this.inOrder();
    const same = all.find(
      (lock) => !lock.isWaiting && lock.owner === owner && lock.mode === mode && lock.kind === kind,
    );
    if (same?.keys.has(key)) return;
    this.time += 1;
    if (same === undefined) {
      this.held.push({ owner, mode, kind, keys: new Set([key]), made: this.time, place: -this.time, isWaiting: false });
      return;
    }
    const isBehind = all.some(({ isWaiting, place }) => isWaiting && place < same.place);
    if (same.keys.size === 0 && isBehind) same.place = -this.time;
    same.keys.add(key);
  }

  /** By `enqueue-waiting` and `queue-place`, a lock that waits goes to the end. */
  private wait({ owner, key, mode, kind }: Asked): void {
    this.time += 1;
    this.held.push({ owner, mode, kind, keys: new Set([key]), made: this.time, place: this.time, isWaiting: true });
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
      lock.isWaiting &&
      own.some((mine) => hasToWait({ ...lock, key: asked.key }, mine));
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
    const lock = this.held.find((one) => one.owner === owner && one.isWaiting)!;
    const granted = this.queueOf(key).filter(({ isWaiting }) => !isWaiting);
    const conflict = granted.reverse().find((one) => hasToWait({ ...lock, key }, one));
    if (conflict !== undefined) return conflict.owner;
    this.time += 1;
    Object.assign(lock, { isWaiting: false, place: -this.time });
    return undefined;
  }

  /** Takes the locks off the record. By `victim`, a lock without a record is still one of its transaction. */
  clear(key: number, isMeant: (lock: Held) => boolean = () => true): void {
    for (const lock of this.queueOf(key).filter(isMeant)) {
      lock.keys.delete(key);
      if (lock.keys.size === 0) lock.isWaiting = false;
    }
  }

  /** By `release-at-end`. */
  release(lock: Held): void {
    this.held = this.held.filter((one) => one !== lock);
  }

  /** Every queue with a lock in it, written out. */
  queues(): Record<string, string[]> {
    const keys = [...new Set(this.held.flatMap((lock) => [...lock.keys]))].sort((one, other) => one - other);
    return Object.fromEntries(keys.map((key) => [String(key), this.queueOf(key).map(textOf)]));
  }

  /** The records of every lock of every transaction. */
  objects(): Record<string, string[]> {
    const written = (owner: Name): string[] =>
      this.ofOwner(owner).map((lock) => `${textOf(lock)}: ${sorted([...lock.keys])}`);
    return Object.fromEntries(NAMES.map((name) => [name, written(name)]));
  }
}

const sorted = (keys: number[]): string => keys.sort((one, other) => one - other).join(" ");

const textOf = ({ owner, mode, kind, isWaiting }: Held): string =>
  `${owner} ${mode} ${kind}${isWaiting ? " waiting" : ""}`;
