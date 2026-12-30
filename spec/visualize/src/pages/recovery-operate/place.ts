import { RECORD } from "./scale";
import { currentLsn, type LogRecord, type PageId, PAGES, type Server, syncedLsn } from "./server";

export const WIDTH = 1120;
export const HEIGHT = 596;
/** The left end of what the rows hold, after the names of the rows. */
export const LEFT = 134;

/** The page is in the same column on the disk and in the memory, so that the two can be compared. */
export const COLUMN = { width: 156, gap: 7 };
export const columnOf = (id: PageId): number => LEFT + PAGES.indexOf(id) * (COLUMN.width + COLUMN.gap);

export const PAGE_HEIGHT = 96;
export const DISK = { y: 1, height: 284 };
export const MEMORY = { y: 295, height: 300 };
/** The tops of the rows. */
export const ROW_TOPS = {
  files: 12,
  copies: 118,
  redo: 190,
  log: 308,
  work: 376,
  buffer: 432,
  transactions: 538,
} as const;
export const COPY_HEIGHT = 30;
export const STRIP_HEIGHT = 40;
export const CARD_HEIGHT = 46;

/** The redo log records that the picture shows, which are the newest. */
export const SHOWN = 16;
export const CELL = 61;

/** The records from the LSN `first`, with the numbers of the older ones that are left out. */
export type Strip = {
  synced: readonly LogRecord[];
  buffered: readonly LogRecord[];
  first: number;
  left: { synced: number; buffered: number };
};

export function stripOf({ disk, memory }: Server): Strip {
  const end = memory === undefined ? syncedLsn(disk) : currentLsn(disk, memory);
  const { redo } = disk;
  const log = memory?.log ?? [];
  const all = [...redo, ...log];
  const first = all.at(-SHOWN)?.start ?? all[0]?.start ?? end;
  const isShown = ({ start }: LogRecord) => start >= first;
  const [synced, buffered] = [redo.filter(isShown), log.filter(isShown)];
  const left = { synced: redo.length - synced.length, buffered: log.length - buffered.length };
  return { synced, buffered, first, left };
}

/** Where the LSN is on the strip of the redo log, which the log buffer shares. */
export const xOfLsn = ({ first }: Strip, lsn: number): number => LEFT + ((lsn - first) / RECORD) * CELL;
