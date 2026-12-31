import { BLOCKS, FIRST_LSN, NEW_MIN, OLD_MIN_LENGTH, OLD_RATIO, OLD_RATIO_DIV } from "./scale";

export type LatchMode = "S" | "X" | "SX";
export type Io = "none" | "read" | "write";

export type Block = {
  id: number;
  page?: number;
  pins: number;
  latch?: LatchMode;
  io: Io;
  /** The clock at the first access. */
  accessedAt?: number;
  /** Whether the read-ahead read the page in, and not a thread that asked for the page. */
  isReadAhead?: boolean;
  newestLsn?: number;
  /** The LSN of the first modification, while the page is dirty. */
  oldestLsn?: number;
  /** The evictions counted when the block last went to the head of the LRU list. */
  evictionsAtHead: number;
};

export type Copy = { page: number; lsn: number };
/** The doublewrite file of a write: of the writes from the tail of the LRU list, or of those from the flush list. */
export type CopyFile = "lru" | "flush";

/** The file of the page IDs written at shutdown, which has another name until it is written whole. */
export type Dump = { pages: readonly number[]; isIncomplete: boolean };
export const DUMP_FILE = "ib_buffer_pool";
/** The ID of the only tablespace, which a line of the dump file has before the page number. */
export const SPACE = 1;

/** A small buffer pool with the files it reads and writes. Lists have their heads first. */
export type Pool = {
  blocks: readonly Block[];
  free: readonly number[];
  /** The block taken out of the free list to read a page into. */
  ready?: number;
  lru: readonly number[];
  flush: readonly number[];
  /** The block of each page in the pool. */
  table: Readonly<Record<number, number>>;
  /** The LSN of each page in the data file, for the pages written since the start. */
  disk: Readonly<Record<number, number>>;
  /** The copies that each doublewrite file got last, in one write. */
  copies?: Readonly<Partial<Record<CopyFile, readonly Copy[]>>>;
  /** The doublewrite file whose copies have to stay, because the data file is not synced since their pages were written. */
  unsynced?: CopyFile;
  dump?: Dump;
  lsn: number;
  /** The LSN up to which the redo log is on disk. */
  redoSynced: number;
  /** Seconds. */
  clock: number;
  evictions: number;
  /** Whether a thread asked for a page since the last round that the page cleaner started a second after another. */
  isActive: boolean;
  /** Whether a thread without a free block has woken the page cleaner since its last round. */
  isWoken?: boolean;
  /** The LSN at the last round that decided a target, which is unset until the first such round after a start. */
  targetLsn?: number;
};

const emptyBlock = (id: number): Block => ({ id, pins: 0, io: "none", evictionsAtHead: 0 });

/** The pool right after the start, with every block in the free list. */
export function startPool(): Pool {
  const blocks = Array.from({ length: BLOCKS }, (_, at) => emptyBlock(at + 1));
  return {
    blocks,
    free: blocks.map(({ id }) => id),
    lru: [],
    flush: [],
    table: {},
    disk: {},
    lsn: FIRST_LSN,
    redoSynced: FIRST_LSN,
    clock: 0,
    evictions: 0,
    isActive: false,
  };
}

export function blockOf(pool: Pool, id: number): Block {
  const block = pool.blocks.find((one) => one.id === id);
  if (block === undefined) throw new Error(`no block: ${id}`);
  return block;
}

export const setBlock = (pool: Pool, id: number, change: Partial<Block>): Pool => ({
  ...pool,
  blocks: pool.blocks.map((block) => (block.id === id ? { ...block, ...change } : block)),
});

/** The length of the Old Sublist of an LRU list, which is 0 while the list has no midpoint. */
export function oldLengthOf(length: number): number {
  if (length < OLD_MIN_LENGTH) return 0;
  return Math.min(Math.floor((length * OLD_RATIO) / OLD_RATIO_DIV), length - NEW_MIN);
}

/** Where the Old Sublist starts in the LRU list. */
export const midpointOf = (pool: Pool): number => pool.lru.length - oldLengthOf(pool.lru.length);

export const isOld = (pool: Pool, id: number): boolean => pool.lru.indexOf(id) >= midpointOf(pool);

/** Whether the next block read into moves the midpoint, which makes that block the head of the Old Sublist. */
export const readMovesMidpoint = (pool: Pool): boolean =>
  pool.lru.length >= OLD_MIN_LENGTH && oldLengthOf(pool.lru.length + 1) === oldLengthOf(pool.lru.length);

export const isDirty = (block: Block): boolean => block.oldestLsn !== undefined;

/** Whether the read-ahead read the page of the block in and no thread has accessed the block since. */
export const isUntouchedAhead = (block: Block): boolean => block.isReadAhead === true && block.accessedAt === undefined;

/** Whether the block can give its place to another page as it is. */
export const isEvictable = (block: Block): boolean => block.pins === 0 && block.io === "none" && !isDirty(block);

/** Takes the block at the head of the free list as the one to read a page into. */
export function takeFree(pool: Pool): Pool {
  const [ready, ...free] = pool.free;
  return { ...pool, free, ready };
}

/** Puts a block at the head of the LRU list, from another place of the list or from outside it. */
export const moveToHead = (pool: Pool, id: number): Pool =>
  setBlock({ ...pool, lru: [id, ...pool.lru.filter((one) => one !== id)] }, id, { evictionsAtHead: pool.evictions });

/** Puts the ready block into the LRU list and the page table as the block of the page. */
export function insertRead(pool: Pool, page: number): Pool {
  const id = pool.ready;
  if (id === undefined) throw new Error("no ready block");
  const added = { ...pool, ready: undefined, table: { ...pool.table, [page]: id } };
  if (pool.lru.length < OLD_MIN_LENGTH) return moveToHead(setBlock(added, id, { page, io: "none" }), id);
  // Right after the block at the head of the Old Sublist, which keeps its place as MySQL keeps it
  const at = midpointOf(pool) + 1;
  return setBlock({ ...added, lru: [...pool.lru.slice(0, at), id, ...pool.lru.slice(at)] }, id, { page, io: "none" });
}

/** Puts the block at the head of the free list in for the page, as another thread does while a thread has the ready block. */
export const insertByOther = (pool: Pool, page: number): Pool => ({
  ...insertRead(takeFree(pool), page),
  ready: pool.ready,
});

/** Gives the ready block back to the head of the free list. */
export function giveBack(pool: Pool): Pool {
  const { ready } = pool;
  if (ready === undefined) throw new Error("no ready block");
  return { ...pool, ready: undefined, free: [ready, ...pool.free] };
}

/** Takes the page out of a block of the LRU list, which then is ready or goes to the head of the free list. */
export function evict(pool: Pool, id: number, to: "ready" | "free"): Pool {
  const { page } = blockOf(pool, id);
  const table = Object.fromEntries(Object.entries(pool.table).filter(([key]) => Number(key) !== page));
  const emptied: Pool = {
    ...pool,
    blocks: pool.blocks.map((block) => (block.id === id ? emptyBlock(id) : block)),
    lru: pool.lru.filter((one) => one !== id),
    flush: pool.flush.filter((one) => one !== id),
    table,
    evictions: pool.evictions + 1,
  };
  return to === "ready" ? { ...emptied, ready: id } : { ...emptied, free: [id, ...pool.free] };
}
