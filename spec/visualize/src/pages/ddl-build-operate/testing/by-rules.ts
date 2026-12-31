import { ROWS } from "../scale";
import type { Kind, Settings } from "../server";
import type { Operation } from "../simulate/run";

type Step = "start" | "scan" | "merge" | "load" | "finish" | "flush";

const PAGE_BYTES = 16 * 1024;
/** The page less 120 bytes of headers, 8 of the trailer and the 2 slots of 2 bytes that every page has. */
const FREE_BYTES = PAGE_BYTES - 120 - 8 - 4;

const times = (count: number, ...steps: Step[]): Step[] => Array.from({ length: count }, () => steps).flat();
const chunk = <T>(list: readonly T[], size: number): T[][] =>
  Array.from({ length: Math.ceil(list.length / size) }, (_, at) => list.slice(at * size, (at + 1) * size));
/** The largest count that meets the condition, which no larger count meets. */
const largest = (isMet: (count: number) => boolean): number => {
  let count = 0;
  while (isMet(count + 1)) count += 1;
  return count;
};

/** What the records take from an empty page, with the slots of the page directory they are counted with. */
const taken = (count: number, size: number): number => count * size + Math.floor((2 * count + 3) / 4);

/** What the rules of the model call for, counted from the number of the steps that were taken. */
export class ByRules {
  private taken = 0;
  private readonly plan: readonly Step[];

  constructor(
    readonly kind: Kind,
    readonly settings: Settings,
  ) {
    // Rules `build-threads` and `keep-scan-order`: the order is kept by one thread
    const batches = chunk(ROWS.slice(0, ROWS.length / this.threads), this.memory);
    this.plan =
      kind === "same order"
        ? ["start", ...batches.flatMap(({ length }): Step[] => ["scan", ...times(length, "load")]), "finish", "flush"]
        : [
            "start",
            ...times(batches.length, "scan"),
            // The flow goes through the merge also when each file has one run
            ...times(Math.max(1, Math.ceil(Math.log2(batches.length))), "merge"),
            ...times(ROWS.length, "load"),
            "finish",
            "flush",
          ];
  }

  get threads(): number {
    return this.kind === "same order" ? 1 : this.settings.threads;
  }

  /** Rule `build-share`, for the only index, in KiB. */
  private get share(): number {
    return this.settings.memory / this.threads;
  }

  /** Rule `build-io-buffer`: the row for the share, and the size in KiB. */
  get buffer(): { row: string; kib: number } {
    const bounds: [number, number][] = [
      [2048, 1024],
      [1024, 512],
      [512, 128],
      [256, 64],
      [65, 32],
      [0, 16 / 2 + 4],
    ];
    const at = bounds.findIndex(([from]) => this.share >= from);
    return { row: `rows.${bounds.length - at}`, kib: bounds[at][1] };
  }

  /** Rule `build-memory`: the row for the share. */
  get memoryRow(): string {
    if (this.share < 16) return "cases.1";
    return this.share <= 64 && this.share < this.buffer.kib * 2 ? "cases.2" : "otherwise";
  }

  /** Rule `build-memory`: the whole entries that a thread holds at most. */
  get memory(): number {
    const kib = { "cases.1": 16, "cases.2": this.share }[this.memoryRow] ?? this.share - this.buffer.kib;
    return Math.floor((kib * 1024) / this.settings.size);
  }

  apply({ kind }: Operation): void {
    const from = this.stage;
    this.taken += 1;
    while (kind === "stage" && this.next !== "done" && this.stage === from) this.taken += 1;
  }

  get next(): Step | "done" {
    return this.plan[this.taken] ?? "done";
  }

  private get stage(): Step | "done" {
    return this.kind === "same order" && this.next === "scan" ? "load" : this.next;
  }

  private did(step: Step): number {
    return this.plan.slice(0, this.taken).filter((one) => one === step).length;
  }

  get isFinished(): boolean {
    return this.did("finish") === 1;
  }

  get isFlushed(): boolean {
    return this.did("flush") === 1;
  }

  /** The numbers that put the rows in the order of the index. */
  private numberOf([key, value]: readonly [number, number]): number {
    return this.kind === "same order" ? key : value;
  }

  private sorted(rows: readonly (readonly [number, number])[]): number[] {
    return rows.map((row) => this.numberOf(row)).toSorted((one, other) => one - other);
  }

  /** The runs in the file of each thread before the bulk load: every pass makes one run of two. */
  get runs(): number[][][] {
    return chunk(ROWS, ROWS.length / this.threads).map((range) => {
      const scanned = range.slice(0, this.did("scan") * this.memory);
      return chunk(scanned, this.memory * 2 ** this.did("merge")).map((run) => this.sorted(run));
    });
  }

  /** Rule `reserved-space`. */
  get reserved(): number {
    const { fill } = this.settings;
    if (fill === 100 && this.kind !== "secondary") return PAGE_BYTES / 16;
    return Math.floor((PAGE_BYTES * (100 - fill)) / 100);
  }

  sizeAt(level: number): number {
    if (level === 0) return this.settings.size;
    return this.kind === "secondary" ? this.settings.size + 4 : 20;
  }

  /** Rule `next-page`, for a page with the records. */
  rowFor(records: number, level: number): string {
    const left = FREE_BYTES - taken(records + 1, this.sizeAt(level));
    if (left < 0) return "cases.1";
    if (records < 2) return "cases.2";
    return left < this.reserved ? "cases.3" : "otherwise";
  }

  private recordsPerPage(level: number): number {
    const size = this.sizeAt(level);
    const fitting = largest((count) => taken(count, size) <= FREE_BYTES);
    const leaving = largest((count) => taken(count, size) <= FREE_BYTES - this.reserved);
    return Math.min(fitting, Math.max(2, leaving));
  }

  /**
   * The pages of each level from the leaves, each as the numbers of its records. A page has a pointer in the level
   * above once a page follows it, and the last one at the end of the bulk load.
   */
  get levels(): (number | "min")[][][] {
    const leaves = chunk(this.sorted(ROWS).slice(0, this.did("load")), this.recordsPerPage(0));
    const levels: (number | "min")[][][] = leaves.length === 0 ? [] : [leaves];
    let firsts = leaves.map(([first]) => first);
    while (firsts.length > 1) {
      const ended = this.isFinished ? firsts : firsts.slice(0, -1);
      const pages = chunk(ended, this.recordsPerPage(levels.length));
      levels.push(pages.map((page, at) => (at === 0 ? ["min", ...page.slice(1)] : page)));
      firsts = pages.map(([first]) => first);
    }
    return levels;
  }
}
