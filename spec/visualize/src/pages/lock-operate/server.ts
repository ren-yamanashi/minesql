import { FIRST_ID, FIRST_KEYS, type Name, NAMES, OLD_ID } from "./scale";

export const LEVELS = ["REPEATABLE READ", "READ COMMITTED"] as const;
export type Level = (typeof LEVELS)[number];

export type Mode = "S" | "X";
export type Kind = "record" | "gap" | "next-key" | "insert-intention";

export const KIND_NAMES: Record<Kind, string> = {
  record: "レコードロック",
  gap: "ギャップロック",
  "next-key": "ネクストキーロック",
  "insert-intention": "挿入意図ロック",
};

/** The key of the record at the end of the page, which is over every other key. */
export const SUPREMUM = Number.POSITIVE_INFINITY;

/** A record of the leaf node with the ID of the transaction that changed it last. */
export type LeafRecord = { key: number; by: number; isDeleted: boolean };

/** One lock of a transaction on the page, with the records whose bits are set, which can be none. */
export type RowLock = {
  no: number;
  owner: Name;
  mode: Mode;
  kind: Kind;
  isWaiting: boolean;
  keys: readonly number[];
};

export type Statement =
  | { kind: "read"; mode: Mode; from: number; to: number }
  | { kind: "update"; key: number }
  | { kind: "delete"; key: number }
  | { kind: "insert"; key: number };

/** A statement that waited or waits, with what it saved before the wait. */
export type Paused = {
  statement: Statement;
  at: number;
  /** How often records had left the page when the position was saved. */
  modified: number;
  returned: readonly number[];
};

/** What the wait slot and the transaction hold while the transaction waits. */
export type Wait = { key: number; target: Name; since: number; reservation: number };

export type Transaction = {
  id: number;
  level: Level;
  /** What the undo log records put back, from the oldest: the record before each change, if there was one. */
  undo: readonly { key: number; before?: LeafRecord }[];
  weight: number;
  /** Set from the lock of a check of a constraint to the end of the statement. */
  isChecking: boolean;
  paused?: Paused;
  wait?: Wait;
};

export type Server = {
  records: readonly LeafRecord[];
  /** The locks on the page in the order of the wait queues, with the granted ones first. */
  locks: readonly RowLock[];
  transactions: Partial<Record<Name, Transaction>>;
  clock: number;
  /** How often a transaction has entered a wait slot. */
  reservations: number;
  nextId: number;
  nextLock: number;
  modified: number;
};

export const startServer = (): Server => ({
  records: FIRST_KEYS.map((key) => ({ key, by: OLD_ID, isDeleted: false })),
  locks: [],
  transactions: {},
  clock: 0,
  reservations: 0,
  nextId: FIRST_ID,
  nextLock: 1,
  modified: 0,
});

export const recordOf = (server: Server, key: number): LeafRecord | undefined =>
  server.records.find((record) => record.key === key);

/** The first record from the key, or the end of the page. */
export const atOrAfter = (server: Server, key: number): number =>
  server.records.find((record) => record.key >= key)?.key ?? SUPREMUM;

export const nextOf = (server: Server, key: number): number =>
  server.records.find((record) => record.key > key)?.key ?? SUPREMUM;

export const queueOf = (server: Server, key: number): RowLock[] =>
  server.locks.filter(({ keys }) => keys.includes(key));

export const locksOf = (server: Server, owner: Name): RowLock[] => server.locks.filter((lock) => lock.owner === owner);

export const waitingNames = (server: Server): Name[] =>
  NAMES.filter((name) => server.transactions[name]?.wait !== undefined);

/** The transaction in progress that changed the record last, which protects it with an implicit lock. */
export function implicitOwner(server: Server, key: number): Name | undefined {
  const by = recordOf(server, key)?.by;
  return NAMES.find((name) => server.transactions[name]?.id === by);
}

/** What the choice of the victim compares. */
export const sumOf = (server: Server, name: Name): number =>
  (server.transactions[name]?.undo.length ?? 0) + locksOf(server, name).length;

export const keyText = (key: number): string => (key === SUPREMUM ? "上端レコード" : `レコード ${key}`);

/** Closes the space that only a key in digits needs after the name of a record. */
export const closeSpaces = (text: string): string => text.replaceAll(/上端レコード (?=[^\w ])/g, "上端レコード");

export const lockName = ({ mode, kind }: { mode: Mode; kind: Kind }): string => `${mode} の${KIND_NAMES[kind]}`;
