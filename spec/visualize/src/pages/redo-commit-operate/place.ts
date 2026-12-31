import { BLOCK, DATA, HEADER } from "../redo-overview/figures/lsn";
import { currentLsn, type Log, type Mtr } from "./log";

/** The log blocks that the picture shows side by side. */
export const SHOWN = 4;
/** The left end and the width of what the rows hold, after the names of the rows. */
export const ROW = { x: 132, width: 984 };
export const WIDTH = ROW.x + ROW.width + 4;
export const HEIGHT = 485;
export const CARD = { y: 4, width: 318, height: 58, gap: 15 };
export const CHIP = { y: 84, width: 156, height: 51, gap: 8 };
export const STRIP = { height: 46 };
/** The tops of the strips of the picture. */
export const STRIPS = { "log-buffer": 199, "os-buffer": 301, disk: 403 } as const;

const FIRST_BLOCK = 16;

/** The number of the first log block in the picture, which has the end of the redo log in its last block or before. */
export const firstShown = (log: Log): number => Math.max(FIRST_BLOCK, Math.floor(currentLsn(log) / BLOCK) - SHOWN + 1);

export const xOf = (first: number, lsn: number): number =>
  ROW.x + ((lsn - first * BLOCK) * ROW.width) / (SHOWN * BLOCK);

export type Span = { from: number; to: number };

/** The ranges of LSN that the records take, one in each log block they are in. */
export function spansOf({ data }: Mtr): Span[] {
  const spans: Span[] = [];
  for (let at = data.from; at < data.to;) {
    const block = Math.floor(at / DATA);
    const end = Math.min(data.to, (block + 1) * DATA);
    const from = block * BLOCK + HEADER + (at - block * DATA);
    spans.push({ from, to: from + end - at });
    at = end;
  }
  return spans;
}
