import { FILE_LSN, FILES } from "./bounds";
import { fileStart, type Space } from "./space";

/** The left end and the width of what the rows hold, after the names of the rows. */
export const ROW = { x: 132, width: 984 };
export const WIDTH = ROW.x + ROW.width + 4;
export const HEIGHT = 414;
export const CARD = { y: 4, width: 318, height: 58, gap: 15 };
export const BAR = { height: 30 };
/** The tops of the bars of the two rows on the scale of the LSN, and of the files. */
export const BARS = { redo: 118, flush: 248, files: 344 } as const;

/** The place of an LSN on the scale, which starts at the oldest file and has room for as many files as the capacity. */
export function xOf({ files }: Space, lsn: number): number {
  const at = (lsn - fileStart(files.oldest)) / (FILES * FILE_LSN);
  return ROW.x + Math.min(Math.max(at, 0), 1) * ROW.width;
}

/** Whether the LSN is after the right end of the scale. */
export const isPast = ({ files }: Space, lsn: number): boolean => lsn > fileStart(files.oldest + FILES);
