import { AGE_FLOOR, AGE_LIMIT } from "../bounds";
import { BLOCKS, BY_LSN_OVER, DIRTY_HIGH, DIRTY_LOW, IO_CAPACITY, IO_CAPACITY_MAX, STEP } from "../scale";
import { type Cleaner, dirtyPages, type Space } from "../space";

/** The two averages after the round, which this page updates in every round that decides a target. */
export function averagesOf({ cleaner, clock, lsn }: Space): Pick<Cleaner, "pageRate" | "lsnRate"> {
  const seconds = Math.max(clock - cleaner.at, 1);
  return {
    pageRate: Math.floor((cleaner.pages / seconds + cleaner.pageRate) / 2),
    lsnRate: Math.floor((cleaner.lsnRate + Math.floor((lsn - cleaner.lsn) / seconds)) / 2),
  };
}

export const ageOf = ({ lsn, tail }: Space): number => lsn - tail;

export function redoRatio(age: number): number {
  if (age < AGE_FLOOR) return 0;
  const f = (age * 100) / AGE_LIMIT;
  return Math.floor((Math.floor(IO_CAPACITY_MAX / IO_CAPACITY) * f * Math.sqrt(f)) / 7.5);
}

export const dirtyRate = (space: Space): number => (dirtyPages(space) * 100) / (BLOCKS + 1);

export function dirtyRatio(space: Space): number {
  const rate = dirtyRate(space);
  return rate < DIRTY_LOW ? 0 : Math.floor((rate * 100) / (DIRTY_HIGH + 1));
}

/** The dirty pages whose first change is at the LSN or before it. */
const countUpTo = (space: Space, lsn: number): number =>
  lsn < space.tail ? 0 : Math.min(dirtyPages(space), Math.floor((lsn - space.tail) / STEP) + 1);

/** The dirty pages whose first change is before the LSN, which are those that a sync flush may write. */
export const countBefore = (space: Space, lsn: number): number =>
  Math.min(dirtyPages(space), Math.max(Math.ceil((lsn - space.tail) / STEP), 0));

export type Target = {
  ratio: { redo: number; dirty: number };
  /** The dirty pages counted from the tail, and the estimate that they give. */
  counted: number;
  estimate: number;
  pages: number;
  /** The pages to ask the only instance of the buffer pool for. */
  asked: number;
};

/** The pages to ask for, where the estimate is the one before the limit of the I/O capacity. */
const askedFor = (pages: number, redo: number, ofInstance: number, estimate: number): number =>
  redo > BY_LSN_OVER ? Math.floor(((ofInstance + 1) * pages) / estimate) + 1 : pages + 1;

const ratiosOf = (space: Space) => ({ redo: redoRatio(ageOf(space)), dirty: dirtyRatio(space) });

/** The target of a round a second after the one before, from the two averages of the round. */
export function targetOf(space: Space, { pageRate, lsnRate }: Pick<Cleaner, "pageRate" | "lsnRate">): Target {
  const ratio = ratiosOf(space);
  const counted = Math.min(countUpTo(space, space.tail + lsnRate * 3), IO_CAPACITY_MAX * 12);
  const ofInstance = Math.floor(counted / 3);
  const whole = Math.max(ofInstance, 1);
  const estimate = Math.min(whole, IO_CAPACITY_MAX * 2);
  const byRatio = Math.floor((IO_CAPACITY * Math.max(ratio.redo, ratio.dirty)) / 100);
  const pages = Math.min(Math.floor((byRatio + pageRate + estimate) / 3), IO_CAPACITY_MAX);
  return { ratio, counted, estimate, pages, asked: pages === 0 ? 0 : askedFor(pages, ratio.redo, ofInstance, whole) };
}

/** The target of a round of the sync flush, which is the estimate up to the limit alone. */
export function syncTargetOf(space: Space, limit: number): Target {
  const ratio = ratiosOf(space);
  const counted = Math.min(countUpTo(space, limit), IO_CAPACITY_MAX * 4);
  const whole = Math.max(counted, 1);
  const estimate = Math.min(whole, IO_CAPACITY_MAX * 2);
  const pages = Math.max(estimate, IO_CAPACITY);
  return { ratio, counted, estimate, pages, asked: askedFor(pages, ratio.redo, counted, whole) };
}
