import { visits } from "../../operate/simulate/trace";
import type { RuleRef } from "../../operate/model-text";
import { compareIn, type Entry, type Server, type Thread } from "../server";
import { entriesIn, memoryOf } from "./memory";
import type { Trace } from "./trace";

const isRead = ({ range, read }: Thread): boolean => read === range.length;

const memoryRule = ({ kind, settings }: Server): RuleRef => ({
  rule: "build-memory",
  part: memoryOf(kind, settings).row,
});

/** Every thread reads as many entries as its memory holds. */
function collect(trace: Trace): void {
  const count = entriesIn(trace.server.kind, trace.server.settings);
  const threads = trace.server.threads.map((thread) => {
    const memory = thread.range.slice(thread.read, thread.read + count);
    return { ...thread, memory, read: thread.read + memory.length };
  });
  trace.set({ threads });
}

/** Reads the next entries, which are in the order of the new index already, for the bulk load. */
export function scanInOrder(trace: Trace): string {
  collect(trace);
  trace.set({ next: "load" });
  trace.show({
    path: visits("build-index", "load-in-scan-order"),
    text: "クラスタ化インデックスを走査し、エントリーをメモリに集める",
    note: "走査した順が、作るインデックスの順なので、一時ファイルに書かない",
    rules: [{ rule: "keep-scan-order" }, { rule: "build-threads", part: "exceptions.1" }, memoryRule(trace.server)],
    focus: { parts: ["memory"] },
  });
  return `${trace.server.threads[0].memory.length} 件のエントリーを、メモリに集めた`;
}

/** Fills the memory of every thread, and writes what it holds as a sorted run to the temporary file. */
export function scan(trace: Trace): string {
  const path = visits("build-index", "scan");
  collect(trace);
  const count = entriesIn(trace.server.kind, trace.server.settings);
  const isFull = trace.server.threads.every(({ memory }) => memory.length === count);
  trace.show({
    path,
    text: "クラスタ化インデックスを走査し、エントリーをメモリに集める",
    note: isFull
      ? "どのスレッドのメモリも、いっぱいになった"
      : "メモリに空きが残っているが、どのスレッドも走査を終えた",
    rules: [{ rule: "build-threads" }, memoryRule(trace.server), { rule: "build-defaults", part: "rows.1" }],
    focus: { parts: ["memory"] },
  });
  const { kind, threads } = trace.server;
  const written = threads.map((thread) => ({
    ...thread,
    memory: [],
    runs: [...thread.runs, thread.memory.toSorted(compareIn(kind))],
  }));
  trace.set({ threads: written, next: written.every(isRead) ? "merge" : "scan" });
  trace.show({
    path,
    text: "メモリのエントリーを並べ替えて、一時ファイルに書く",
    note: "書くたびに、並べ替え済みの並びが、スレッドのファイルに 1 つ増える",
    rules: [{ rule: "write-sorted-run" }, { rule: "build-file-directory" }],
    focus: { parts: ["file"] },
  });
  return trace.server.next === "merge" ? "すべての行を走査した" : "メモリが空き、続きを走査できる";
}

function mergeTwo(one: readonly Entry[], other: readonly Entry[], compare: ReturnType<typeof compareIn>): Entry[] {
  const [left, right] = [[...one], [...other]];
  const merged: Entry[] = [];
  while (left.length > 0 && right.length > 0) {
    merged.push(...(compare(left[0], right[0]) < 0 ? left : right).splice(0, 1));
  }
  return [...merged, ...left, ...right];
}

/** Merges the runs of each file two at a time, once through the file. */
export function merge(trace: Trace): string {
  const compare = compareIn(trace.server.kind);
  const threads = trace.server.threads.map((thread) => ({
    ...thread,
    runs: thread.runs.flatMap((run, at) => (at % 2 === 0 ? [mergeTwo(run, thread.runs[at + 1] ?? [], compare)] : [])),
  }));
  const isOdd = trace.server.threads.some(({ runs }) => runs.length % 2 === 1);
  // The threads read as many rows as each other, so that their files have as many runs
  const isSingle = trace.server.threads.every(({ runs }) => runs.length === 1);
  const isSorted = threads.every(({ runs }) => runs.length === 1);
  trace.set({ threads, next: isSorted ? "load" : "merge" });
  trace.show({
    path: visits("build-index", "sort"),
    text: isSingle ? "一時ファイルの並びは、マージせずに済む" : "一時ファイルの並びを、2 つずつマージする",
    note: isSingle
      ? "すべてのエントリーがメモリに 1 度で入ったので、どのファイルの並びも、初めから 1 つだけである"
      : `2 つの並びの先頭を比べ、小さい方から順に取ると、1 つの並びになる${isOdd ? "。相手の無い並びは、そのまま残る" : ""}`,
    rules: [{ rule: "merge-runs" }],
    focus: { parts: ["file"] },
  });
  return isSorted ? "どのファイルも、1 つの並びになった" : "まだ、2 つ以上の並びが残っている";
}
