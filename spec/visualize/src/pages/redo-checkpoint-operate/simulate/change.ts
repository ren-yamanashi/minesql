import { FREE_CHECK } from "../bounds";
import { PAGES, STEP } from "../scale";
import { dirtyPages, freeLimit, isWaiting, mib } from "../space";
import { useSpares } from "./files";
import type { Trace } from "./trace";

/** The pages that threads change before one of them finds the current LSN over the limit. */
function countOf({ lsn }: { lsn: number }, limit: number): number {
  const untilOver = Math.floor((limit - lsn) / STEP) + 1;
  return Math.min(PAGES, untilOver);
}

/** Threads go on changing pages, each after a check of the free space. */
export function change(trace: Trace): void {
  const { space } = trace;
  const limit = freeLimit(space);
  trace.show({
    text: "新しい変更を始めるスレッドが、redo ログファイルの空きを確かめる",
    note: `空きの限界は、前回のチェックポイントの LSN ${space.checkpoint.lsn} + 空きの確認の容量 ${FREE_CHECK} = ${limit}。今の LSN ${space.lsn} は空きの限界を超えていないので、待たずに変更を始める`,
    rules: [{ rule: "free-check-before-start" }, { rule: "free-check-limit" }],
    focus: ["changes", "lsn"],
  });
  const pages = countOf(space, limit);
  trace.space = { ...space, lsn: space.lsn + pages * STEP };
  const { lsn } = trace.space;
  trace.show({
    text: `${pages} ページを変更する`,
    note: `redo ログを ${mib(lsn - space.lsn)} 書き、今の LSN は ${lsn} になる。フラッシュリストのダーティーページは ${dirtyPages(trace.space)} ページになる${
      dirtyPages(space) === 0 ? "" : "。フラッシュリストの末尾は変わらない"
    }`,
    focus: ["changes", "lsn"],
  });
  useSpares(trace);
  if (!isWaiting(trace.space)) {
    trace.end(`今の LSN が ${lsn} になった。空きの限界まで、あと ${mib(limit - lsn)}`);
    return;
  }
  trace.space = { ...trace.space, checkpointer: { ...trace.space.checkpointer, isWoken: true } };
  trace.show({
    text: "次の変更を始めるスレッドが、チェックポイントが進むまで待つ",
    note: `今の LSN ${lsn} が、空きの限界 ${limit} を超えた。スレッドはチェックポイントのスレッドを起こし、チェックポイントの LSN が進んで空きの限界が今の LSN 以上になるまで待つ`,
    rules: [{ rule: "free-check-wait" }, { rule: "free-check-limit" }],
    focus: ["changes", "checkpointer", "lsn"],
    result: "新しい変更を始めるスレッドが、空きを待っている",
  });
}
