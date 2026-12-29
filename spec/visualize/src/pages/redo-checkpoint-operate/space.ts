import { FILE_LSN, FILES, FREE_CHECK, MARGIN, SYNC } from "./bounds";
import { STEP, WINDOW } from "./scale";

const FIRST_FILE_LSN = 8192;
const FIRST_LSN = 8204;

/** What the page cleaner keeps from one round to the next. */
export type Cleaner = {
  /** The LSN and the clock when it last updated its two averages. */
  lsn: number;
  at: number;
  /** The pages that its last round with a target wrote, which the next averages count. */
  pages: number;
  pageRate: number;
  lsnRate: number;
  /** Whether its last round was one of the sync flush. */
  isSyncing: boolean;
  /** Whether the checkpointer requested a sync flush after its last round, which starts the next one at once. */
  isWoken: boolean;
  /** The LSN and the clock at its last round a second after the one before. A newer LSN is work of the server. */
  seen: number;
  timedAt: number;
};

export type Checkpoint = { lsn: number; at: number; block: 1 | 3 };

export type Space = {
  clock: number;
  /** The current LSN, up to which every change is in the flush list and is synchronized. */
  lsn: number;
  /** The LSN of the first change of the block at the tail of the flush list, or the current LSN when the list is empty. */
  tail: number;
  checkpoint: Checkpoint;
  /** The largest candidate for the checkpoint that a thread has calculated, which the next one is never under. */
  candidate: number;
  /** The numbers of the oldest file and of the one being written, and how many spare files follow it. */
  files: { oldest: number; current: number; spares: number };
  cleaner: Cleaner;
  /** The LSN at the last round of the checkpointer that waited a second, and whether a waiting thread woke it. */
  checkpointer: { seen: number; isWoken: boolean };
};

export const startSpace = (): Space => ({
  clock: 0,
  lsn: FIRST_LSN,
  tail: FIRST_LSN,
  checkpoint: { lsn: FIRST_LSN, at: 0, block: 1 },
  candidate: FIRST_LSN,
  files: { oldest: 0, current: 0, spares: FILES - 1 },
  cleaner: {
    lsn: FIRST_LSN,
    at: 0,
    pages: 0,
    pageRate: 0,
    lsnRate: 0,
    isSyncing: false,
    isWoken: false,
    seen: FIRST_LSN,
    timedAt: 0,
  },
  checkpointer: { seen: FIRST_LSN, isWoken: false },
});

export const dirtyPages = ({ lsn, tail }: Space): number => (lsn - tail) / STEP;

export const freeLimit = ({ checkpoint }: Space): number => checkpoint.lsn + FREE_CHECK;

/** Whether a thread that starts a new change has to wait for a checkpoint. */
export const isWaiting = (space: Space): boolean => space.lsn > freeLimit(space);

export function candidateOf(space: Space): number {
  const { lsn, tail, candidate } = space;
  return Math.max(dirtyPages(space) === 0 ? lsn : tail - WINDOW, candidate);
}

/** The space after a thread calculated the candidate. */
export const withCandidate = (space: Space): Space => ({ ...space, candidate: candidateOf(space) });

/** The distance that the bound of the synchronous flush limits. */
export const gapOf = (space: Space): number => space.lsn + MARGIN - candidateOf(space);

/** The LSN up to which the checkpointer requests a synchronous flush, or nothing when the free space is enough. */
export const requestedLsn = (space: Space): number | undefined =>
  gapOf(space) > SYNC ? space.lsn + MARGIN - SYNC + WINDOW : undefined;

/** The number of the file that holds the LSN. */
export const fileOf = (lsn: number): number => Math.floor((lsn - FIRST_FILE_LSN) / FILE_LSN);

/** The first LSN that the file holds. */
export const fileStart = (file: number): number => FIRST_FILE_LSN + file * FILE_LSN;

export const fileName = (file: number, isSpare = false): string => `#ib_redo${file}${isSpare ? "_tmp" : ""}`;

export const mib = (bytes: number): string => `${(bytes / (1024 * 1024)).toFixed(1)} MiB`;
