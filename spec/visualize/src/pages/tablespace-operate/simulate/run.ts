import { ROOT_PAGE, segmentText, type Space } from "../space";
import { allocate, type Request } from "./allocate";
import { dropTree, freePage } from "./free";
import { kindText, type ReserveKind, release, reserve } from "./reserve";
import { type Frame, Trace } from "./trace";

export type Operation =
  | ({ kind: "allocate" } & Request)
  | { kind: "free"; page: number }
  | { kind: "drop"; stop?: "leaf" }
  | { kind: "reserve"; as: ReserveKind; extents: number }
  | { kind: "release" }
  | { kind: "disk"; isFull: boolean };

/** What the operation is called where "ときの処理" follows. */
export function operationText(operation: Operation): string {
  switch (operation.kind) {
    case "allocate":
      return `${segmentText[operation.segment]} が、ページ ${operation.hint} をヒントにページを要求する`;
    case "free":
      return `ページ ${operation.page} を解放する`;
    case "drop":
      return operation.stop === "leaf"
        ? `B+Tree を消す操作を、${segmentText.leaf} を解放したところで止める`
        : "B+Tree を消す";
    case "reserve":
      return `${kindText[operation.as]}の操作が、${operation.extents} extent を予約する`;
    case "release":
      return "予約した操作が終わる";
    case "disk":
      return operation.isFull ? "ディスクの空きが無くなる" : "ディスクに空きができる";
  }
}

/** The pages that the reader may free, which the root page is not because the B+Tree has it as long as it lives. */
export const freeablePages = ({ owners }: Space): number[] =>
  Object.keys(owners)
    .map(Number)
    .filter((page) => owners[page] !== "management" && page !== ROOT_PAGE);

export function canRun(space: Space, operation: Operation): boolean {
  const { segments, reserved } = space;
  // The segment of the leaf nodes is the first that a drop frees, so the B+Tree is whole while it lives
  const isAlive = segments.leaf !== undefined;
  switch (operation.kind) {
    case "allocate":
      return isAlive;
    case "free":
      return isAlive && freeablePages(space).includes(operation.page);
    case "drop":
      // A drop that stopped after the segment of the leaf nodes can only go on to its end
      if (operation.stop === undefined) return segments.branch !== undefined && reserved === undefined;
      return isAlive && reserved === undefined;
    case "reserve":
      return isAlive && reserved === undefined;
    case "release":
      return reserved !== undefined;
    case "disk":
      return space.isDiskFull !== operation.isFull;
  }
}

function changeDisk(trace: Trace, isDiskFull: boolean): void {
  trace.space = { ...trace.space, isDiskFull };
  trace.show({
    text: isDiskFull ? "ファイルを伸ばせなくする" : "ファイルを伸ばせるようにする",
    focus: { part: "size" },
  });
  trace.end(isDiskFull ? "この後は、ファイルを伸ばせない" : "この後は、ファイルを伸ばせる");
}

function traceOf(space: Space, operation: Operation): Trace {
  const trace = new Trace(space);
  if (!canRun(space, operation)) return trace;
  if (operation.kind === "allocate") allocate(trace, operation);
  if (operation.kind === "free") freePage(trace, operation.page);
  if (operation.kind === "drop") dropTree(trace, operation.stop);
  if (operation.kind === "reserve") reserve(trace, operation.as, operation.extents);
  if (operation.kind === "release") release(trace);
  if (operation.kind === "disk") changeDisk(trace, operation.isFull);
  return trace;
}

export const run = (space: Space, operation: Operation): Frame[] => traceOf(space, operation).frames;

/** The state that a list of operations leaves. */
export const after = (space: Space, operations: readonly Operation[]): Space =>
  operations.reduce((now, operation) => run(now, operation).at(-1)?.space ?? now, space);
