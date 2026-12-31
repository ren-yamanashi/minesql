import {
  CHILD_SIZE,
  CLUSTERED_POINTER_SIZE,
  EMPTY_FREE,
  INDEXES,
  MAX_FILL,
  type Memory,
  ROOT_PAGE,
  ROWS,
  type Size,
} from "./scale";

/** What is made: a secondary index, or the clustered index of a rebuilt table, whose order of the primary key may change. */
export const KINDS = ["secondary", "same order", "new order"] as const;
export type Kind = (typeof KINDS)[number];
/** The memory is that of the whole build, which its threads share. */
export type Settings = { fill: number; threads: 1 | 2; size: Size; memory: Memory };

/** An entry of the new index, from the row with the primary key and the value of c. */
export type Entry = { key: number; value: number };

/** The leftmost record of a level above the leaves is smaller than every key. */
export type PageRecord = { entry: Entry | "min"; size: number; child?: number };
export type Page = {
  no: number;
  level: number;
  records: readonly PageRecord[];
  free: number;
  state: "filling" | "in flush list" | "written";
};

export type Thread = {
  range: readonly Entry[];
  /** How many entries of the range the thread has read. */
  read: number;
  memory: readonly Entry[];
  /** The sorted runs in the temporary file of the thread. */
  runs: readonly (readonly Entry[])[];
};

/** What the build does next, in the order of the steps. */
export type Next = "start" | "scan" | "merge" | "load" | "finish" | "flush" | "done";

/** What a finished build has made: the number of pages of each level, from the leaves. */
export type Result = { kind: Kind; settings: Settings; levels: readonly number[] };

export type Server = {
  kind: Kind;
  settings: Settings;
  next: Next;
  threads: readonly Thread[];
  /** The page of the root, which is there before the build and has no record until its end. */
  root: Page;
  /** The other pages, in the order in which they were allocated. */
  pages: readonly Page[];
  redo: readonly ({ kind: "page"; no: number } | { kind: "load mark" })[];
  /** What the build before made, to compare with. */
  previous?: Result;
};

export const DEFAULT_SETTINGS: Settings = { fill: MAX_FILL, threads: 2, size: 3060, memory: 6 };

export const isClustered = (kind: Kind): boolean => kind !== "secondary";

/** The order of the new index. */
export const compareIn = (kind: Kind) => (one: Entry, other: Entry) =>
  kind === "same order" ? one.key - other.key : one.value - other.value;

export const emptyPage = (no: number, level: number): Page => ({
  no,
  level,
  records: [],
  free: EMPTY_FREE,
  state: "filling",
});

/** The scan of a rebuild that keeps the order of the primary key has one thread, whatever the settings say. */
export const threadsOf = (kind: Kind, { threads }: Settings): number => (kind === "same order" ? 1 : threads);

/** How many entries a thread collects for an index before it writes them. */
export const shareOf = (kind: Kind, settings: Settings): number =>
  settings.memory / (threadsOf(kind, settings) * INDEXES);

export function startServer(
  kind: Kind = "secondary",
  settings: Settings = DEFAULT_SETTINGS,
  previous?: Result,
): Server {
  const entries = ROWS.map(([key, value]) => ({ key, value }));
  const count = threadsOf(kind, settings);
  const share = entries.length / count;
  const threads = Array.from({ length: count }, (_, at) => ({
    range: entries.slice(at * share, (at + 1) * share),
    read: 0,
    memory: [],
    runs: [],
  }));
  return { kind, settings, next: "start", threads, root: emptyPage(ROOT_PAGE, 0), pages: [], redo: [], previous };
}

export const pointerSize = ({ kind, settings }: Server): number =>
  isClustered(kind) ? CLUSTERED_POINTER_SIZE : settings.size + CHILD_SIZE;

export const pagesAt = ({ pages }: Pick<Server, "pages">, level: number): Page[] =>
  pages.filter((page) => page.level === level);

export const topLevel = ({ pages }: Pick<Server, "pages">): number => Math.max(...pages.map(({ level }) => level));

/** What the build has made, or nothing before the root has its records. */
export function resultOf({ kind, settings, root, pages }: Server): Result | undefined {
  if (root.records.length === 0) return undefined;
  const below = Array.from({ length: root.level }, (_, level) => pagesAt({ pages }, level).length);
  return { kind, settings, levels: [...below, 1] };
}

/** The value by which the entry is put in order. */
export const orderText = (kind: Kind, { key, value }: Entry): string => String(kind === "same order" ? key : value);

/** A secondary index holds the value and the primary key, and a clustered index the whole row. */
export const entryText = (kind: Kind, { key, value }: Entry): string =>
  kind === "secondary" ? `(${value}, ${key})` : `id ${key}、c ${value} の行`;
