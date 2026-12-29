import { BLOCK, lsnOf } from "../redo-overview/figures/lsn";

const floorTo = (value: number, unit: number = BLOCK): number => Math.floor(value / unit) * unit;
const ceilTo = (value: number, unit: number = BLOCK): number => Math.ceil(value / unit) * unit;

export const PAGE_SIZE = 16384;
const CAPACITY = 100 * 1024 * 1024;
export const FILES = 32;
const FILE_HEADER = 2048;

export const FILE_SIZE = floorTo(CAPACITY / FILES, PAGE_SIZE);
/** The range of LSN that one file holds. */
export const FILE_LSN = FILE_SIZE - FILE_HEADER;

export const LOGICAL = (CAPACITY * 30) / FILES - (31 * FILE_HEADER + 131072);
export const WRITER = floorTo(LOGICAL - ceilTo(FILE_SIZE / 10));
export const OTHERS = floorTo((WRITER * 95) / 100);
/** The bounds of a distance that has the margin of the free check in it. */
export const SYNC = floorTo((OTHERS * 15) / 16);
export const AGGRESSIVE = floorTo(OTHERS - OTHERS / 32);
export const ADAPTIVE = floorTo(OTHERS - OTHERS / 8);

/** The bytes of data that threads can write at the same time, without the dynamic metadata, which this page leaves out. */
export const CONCURRENCY = 4 * PAGE_SIZE * 10 + 4096 + floorTo((OTHERS * 5) / 100);
export const MARGIN = lsnOf(CONCURRENCY);
export const FREE_CHECK = floorTo(OTHERS - MARGIN);

export const AGE_LIMIT = floorTo(ADAPTIVE - MARGIN);
/** The age under which the amount of redo log does not make the page cleaner write. */
export const AGE_FLOOR = Math.floor((floorTo(OTHERS - MARGIN) * 10) / 100);
