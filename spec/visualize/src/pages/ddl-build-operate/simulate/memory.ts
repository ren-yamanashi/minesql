import { INDEXES, PAGE_SIZE } from "../scale";
import { type Kind, type Settings, threadsOf } from "../server";

export const KIB = 1024;
const MIB = 1024 * KIB;

/** The memory in which a thread collects the entries for an index, in bytes, by the rows of the rules. */
export type EntryMemory = {
  /** The memory of the build divided among the threads and the indexes. */
  share: number;
  buffer: number;
  bufferRow: `rows.${number}`;
  size: number;
  row: "cases.1" | "cases.2" | "otherwise";
};

/** The buffer for the reads and the writes of the temporary file, by the row of the rule `build-io-buffer`. */
function bufferFor(share: number): Pick<EntryMemory, "buffer" | "bufferRow"> {
  if (share <= 64 * KIB) return { buffer: PAGE_SIZE / 2 + 4 * KIB, bufferRow: "rows.1" };
  if (share < 256 * KIB) return { buffer: 32 * KIB, bufferRow: "rows.2" };
  if (share < 512 * KIB) return { buffer: 64 * KIB, bufferRow: "rows.3" };
  if (share < MIB) return { buffer: 128 * KIB, bufferRow: "rows.4" };
  if (share < 2 * MIB) return { buffer: 512 * KIB, bufferRow: "rows.5" };
  return { buffer: MIB, bufferRow: "rows.6" };
}

export function divideMemory(memory: number, threads: number, indexes: number): EntryMemory {
  const share = memory / (threads * indexes);
  const buffered = { share, ...bufferFor(share) };
  if (share < PAGE_SIZE) return { ...buffered, size: PAGE_SIZE, row: "cases.1" };
  if (share <= 64 * KIB && share < buffered.buffer * 2) return { ...buffered, size: share, row: "cases.2" };
  return { ...buffered, size: share - buffered.buffer, row: "otherwise" };
}

export const memoryOf = (kind: Kind, settings: Settings): EntryMemory =>
  divideMemory(settings.memory * KIB, threadsOf(kind, settings), INDEXES);

/** How many entries a thread collects for an index before it writes them. */
export const entriesIn = (kind: Kind, settings: Settings): number =>
  Math.floor(memoryOf(kind, settings).size / settings.size);
