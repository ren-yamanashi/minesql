import { visits } from "../../operate/simulate/trace";
import type { Next, Page, Server } from "../server";
import { finish, load } from "./load";
import { memoryOf } from "./memory";
import { merge, scan, scanInOrder } from "./sort";
import { type Frame, Trace } from "./trace";

/** One step of the build, or all the steps up to the next stage. */
export type Operation = { kind: "step" } | { kind: "stage" };

function start(trace: Trace): string {
  const { kind, settings } = trace.server;
  const isKept = kind === "same order";
  trace.set({ next: "scan" });
  trace.show({
    path: visits("build-index", `is-order-kept:${isKept ? "yes" : "no"}`),
    note: isKept
      ? "主キーの定義を変えないので、走査した順のまま入れられる"
      : "走査した順は、作るインデックスの順と違うので、並べ替えてから入れる",
    rules: [
      { rule: "build-config" },
      isKept ? { rule: "keep-scan-order" } : { rule: "build-threads" },
      { rule: "build-share" },
      { rule: "build-io-buffer", part: memoryOf(kind, settings).bufferRow },
    ],
    focus: { parts: ["settings"] },
  });
  return isKept ? "一時ファイルを使わずに構築する" : "一時ファイルで並べ替えて構築する";
}

const written = (page: Page): Page => ({ ...page, state: "written" });

function flush(trace: Trace): string {
  const { pages, root, redo } = trace.server;
  trace.set({ pages: pages.map(written), root: written(root) });
  trace.show({
    path: visits("build-index", "flush-pages"),
    note: "一括ロードはページの中身を redo ログに書いていないので、ページを書き出して残す",
    rules: [{ rule: "bulk-load-no-redo" }],
    focus: { parts: ["flush list"] },
  });
  trace.set({ redo: [...redo, { kind: "load mark" }], next: "done" });
  trace.show({
    path: visits("build-index", "is-mark-skipped:no", "write-load-mark"),
    note: "他のトランザクションの書き込みを止めていないので、印を書く",
    focus: { parts: ["redo"] },
  });
  return "インデックスの構築が終わった";
}

/** What the build does, by the name of the step. */
const STEPS: Record<Exclude<Next, "done">, (trace: Trace) => string> = {
  start,
  scan: (trace) => (trace.server.kind === "same order" ? scanInOrder(trace) : scan(trace)),
  merge,
  load,
  finish,
  flush,
};

/** What the button of a step says. */
export const NEXT_TEXTS: Record<Next, string> = {
  start: "構築を始める",
  scan: "メモリに入る分を走査する",
  merge: "並びを 2 つずつマージする",
  load: "次のエントリーを入れる",
  finish: "ルートのページを作る",
  flush: "ページを書き出す",
  done: "構築は終わった",
};

/** What the button of a stage says. */
const STAGE_TEXTS: Record<Next, string> = {
  ...NEXT_TEXTS,
  scan: "すべての行を走査する",
  merge: "1 つの並びになるまでマージする",
  load: "すべてのエントリーを入れる",
};

/** The scan and the bulk load take turns when the order is kept, and are one stage. */
const stageOf = ({ kind, next }: Server): Next => (kind === "same order" && next === "scan" ? "load" : next);

export const operationText = (server: Server, { kind }: Operation): string =>
  kind === "step" ? NEXT_TEXTS[server.next] : STAGE_TEXTS[stageOf(server)];

function takeStep(trace: Trace): string {
  const { next } = trace.server;
  return next === "done" ? "" : STEPS[next](trace);
}

/** The steps of one operation, or none when the build is over. */
export function run(server: Server, { kind }: Operation): Frame[] {
  if (server.next === "done") return [];
  const trace = new Trace(server);
  let result = takeStep(trace);
  while (kind === "stage" && stageOf(trace.server) === stageOf(server)) result = takeStep(trace);
  return trace.end(result);
}

/** The steps of several operations as those of one, of which only the last leaves a result. */
export function runAll(server: Server, operations: readonly Operation[]): Frame[] {
  const frames: Frame[] = [];
  for (const operation of operations) frames.push(...run(frames.at(-1)?.server ?? server, operation));
  return frames.map((frame, at) => (at === frames.length - 1 ? frame : { ...frame, result: undefined }));
}

export const after = (server: Server, operations: readonly Operation[]): Server =>
  runAll(server, operations).at(-1)?.server ?? server;
