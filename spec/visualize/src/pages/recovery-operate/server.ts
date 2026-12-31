import { FIRST_LSN, RECORD, type TransactionId, TRANSACTIONS } from "./scale";

export const PAGES = ["page4", "page7", "undo1", "undo2", "undo3", "header"] as const;
export type PageId = (typeof PAGES)[number];

export const ROWS = [10, 20, 30, 40] as const;
export type RowId = (typeof ROWS)[number];

/** A row with the transaction that changed it last. The two are the rollback pointer: the nth record of its undo log. */
export type Row = { value: number; by?: TransactionId; nth?: number };
export type UndoRecord = { row: RowId; old: Row };
/** An undo log is "kept" once its transaction is over, since it is small enough for another one to use. */
export type UndoState = "unused" | "active" | "kept";

export type Body =
  | { kind: "data"; rows: Partial<Record<RowId, Row>> }
  | { kind: "undo"; state: UndoState; records: readonly UndoRecord[] }
  /** The History List, with the newest undo log at its head. */
  | { kind: "header"; history: readonly TransactionId[] };

export type Page = { lsn: number; body: Body };
/** The checksum of a torn page does not match. */
export type DiskPage = Page & { isTorn: boolean };
/** A page is dirty while it has the LSN of its first change. */
export type BufferPage = Page & { firstLsn?: number };

export type Change =
  | { kind: "undo-record"; nth: number; record: UndoRecord }
  | { kind: "row"; row: RowId; to: Row }
  | { kind: "undo-end" }
  | { kind: "history"; to: readonly TransactionId[] };

/** A redo log record. One without a page is the mark at the end of a mini-transaction of two records or more. */
export type LogRecord = {
  start: number;
  by: TransactionId;
  isAlone: boolean;
  page?: PageId;
  change?: Change;
};

export type Copy = { page: PageId; content: Page };
export type HashEntry = { record: LogRecord; page: PageId; end: number; fate?: "applied" | "skipped" };

/** What stays when the server stops. */
export type Disk = {
  pages: Record<PageId, DiskPage>;
  flushLsn: number;
  copies: readonly Copy[];
  redo: readonly LogRecord[];
  checkpoint: number;
};

export type TransactionState = "idle" | "active" | "waiting" | "committed" | "restored" | "rolled-back" | "ended";
export type Transaction = { id: TransactionId; state: TransactionState; commitLsn?: number };

/** How much of a crash recovery a startup leaves out. */
export type ForceLevel = 0 | 1 | 2 | 3 | 4 | 5 | 6;

/** What is lost when the server stops. */
export type Memory = {
  /** How the server was started. A startup of the level 6 is read-only. */
  force: ForceLevel;
  isReadOnly: boolean;
  log: readonly LogRecord[];
  pages: Partial<Record<PageId, BufferPage>>;
  transactions: readonly Transaction[];
  /** The copies and the hash are there during a startup only. */
  copies?: readonly Copy[];
  hash?: readonly HashEntry[];
};

export type Setting = 0 | 1 | 2;
/** How the server stopped, with the transactions as they were, which no step of a startup can see. */
export type Stop = { how: "crash" | "torn" | Setting; transactions: readonly Transaction[] };
/** What becomes of the changes of a transaction that the stop found. */
export type Fate = { id: TransactionId; is: "remains" | "lost" | "undone" };

export type Server = { disk: Disk; memory?: Memory; stop?: Stop; fates?: readonly Fate[] };

export const pageOf = (row: RowId): PageId => (row === 10 || row === 20 ? "page4" : "page7");
export const undoPageOf = (id: TransactionId): PageId => `undo${id}`;

const pageNames: Record<PageId, string> = {
  page4: "ページ 4",
  page7: "ページ 7",
  undo1: "undo ページ 1",
  undo2: "undo ページ 2",
  undo3: "undo ページ 3",
  header: "ロールバックセグメントのヘッダー",
};
export const pageName = (id: PageId): string => pageNames[id];
/** The name before a word in Japanese. Only a name that ends in a number has a space after it. */
export const pageThen = (id: PageId, word: string): string => `${pageName(id)}${id === "header" ? "" : " "}${word}`;
/** The same with the file it is in. Only a name that starts in English has a space before it. */
export const filePageThen = (id: PageId, word: string): string =>
  `データファイルの${pageName(id).startsWith("undo") ? " " : ""}${pageThen(id, word)}`;

export const endOf = ({ start }: LogRecord): number => start + RECORD;
const lastLsn = (records: readonly LogRecord[], none: number): number => {
  const last = records.at(-1);
  return last === undefined ? none : endOf(last);
};
export const syncedLsn = ({ redo }: Disk): number => lastLsn(redo, FIRST_LSN);
export const currentLsn = (disk: Disk, memory: Memory): number => lastLsn(memory.log, syncedLsn(disk));

export const transactionOf = ({ transactions }: Memory, id: TransactionId): Transaction =>
  transactions.find((one) => one.id === id) as Transaction;
export const inState = ({ transactions }: Memory, state: TransactionState): TransactionId[] =>
  transactions.filter((one) => one.state === state).map(({ id }) => id);

/** Whether the threads of the background rollback and the purge run. */
export const runsBackground = ({ force, isReadOnly }: Memory): boolean => force < 2 && !isReadOnly;

export const dirtyPages = ({ pages }: Memory): PageId[] =>
  PAGES.filter((id) => pages[id] !== undefined && pages[id].firstLsn !== undefined);

/** The page as the server sees it: that of the buffer pool, or the one that a read would bring there. */
export function seenPage({ disk, memory }: Server, id: PageId): BufferPage {
  const { lsn, body } = disk.pages[id];
  return memory?.pages[id] ?? { lsn, body };
}

export function rowOf(server: Server, row: RowId): Row {
  const { body } = seenPage(server, pageOf(row));
  return (body.kind === "data" && body.rows[row]) || { value: 0 };
}

export function undoOf(server: Server, id: TransactionId): { state: UndoState; records: readonly UndoRecord[] } {
  const { body } = seenPage(server, undoPageOf(id));
  return body.kind === "undo" ? body : { state: "unused", records: [] };
}

export function historyOf(server: Server): readonly TransactionId[] {
  const { body } = seenPage(server, "header");
  return body.kind === "header" ? body.history : [];
}

/** The body of the page after the change of a redo log record. */
export function applyChange(body: Body, change: Change): Body {
  if (body.kind === "data" && change.kind === "row")
    return { ...body, rows: { ...body.rows, [change.row]: change.to } };
  if (body.kind === "undo" && change.kind === "undo-record")
    return { ...body, state: "active", records: [...body.records.slice(0, change.nth - 1), change.record] };
  if (body.kind === "undo" && change.kind === "undo-end") return { ...body, state: "kept" };
  if (body.kind === "header" && change.kind === "history") return { ...body, history: change.to };
  throw new Error(`${change.kind} is not a change of a page of the kind ${body.kind}`);
}

const undoPage = (): Body => ({ kind: "undo", state: "unused", records: [] });

const firstBodies: Record<PageId, Body> = {
  page4: { kind: "data", rows: { 10: { value: 15 }, 20: { value: 25 } } },
  page7: { kind: "data", rows: { 30: { value: 35 }, 40: { value: 45 } } },
  undo1: undoPage(),
  undo2: undoPage(),
  undo3: undoPage(),
  header: { kind: "header", history: [] },
};

const eachPage = <Item>(make: (id: PageId) => Item): Record<PageId, Item> =>
  Object.fromEntries(PAGES.map((id) => [id, make(id)])) as Record<PageId, Item>;

export const startServer = (): Server => ({
  disk: {
    pages: eachPage((id) => ({ lsn: FIRST_LSN, body: firstBodies[id], isTorn: false })),
    flushLsn: FIRST_LSN,
    copies: [],
    redo: [],
    checkpoint: FIRST_LSN,
  },
  memory: {
    force: 0,
    isReadOnly: false,
    log: [],
    pages: eachPage((id) => ({ lsn: FIRST_LSN, body: firstBodies[id] })),
    transactions: TRANSACTIONS.map((id) => ({ id, state: "idle" })),
  },
});
