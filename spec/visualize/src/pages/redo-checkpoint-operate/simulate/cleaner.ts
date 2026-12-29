import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { AGE_FLOOR, SYNC } from "../bounds";
import { BY_LSN_OVER, IDLE_PERCENT, IO_CAPACITY, IO_CAPACITY_MAX, STEP } from "../scale";
import { type Cleaner, dirtyPages, gapOf, mib, requestedLsn } from "../space";
import { ageOf, averagesOf, countBefore, dirtyRate, syncTargetOf, type Target, targetOf } from "./target";
import type { Trace } from "./trace";

const steps = (...names: string[]) => visits("cleaner-round", ...names);

const setCleaner = (trace: Trace, part: Partial<Cleaner>): void => {
  trace.space = { ...trace.space, cleaner: { ...trace.space.cleaner, ...part } };
};

/** Writes the pages from the tail of the flush list, and gives how many it wrote. */
function write(trace: Trace, pages: number, why: string, rules: RuleRef[] = []): void {
  const { tail } = trace.space;
  const isEmptied = pages === dirtyPages(trace.space);
  if (pages > 0) {
    trace.space = { ...trace.space, tail: tail + pages * STEP };
    trace.show({
      text: `フラッシュリストの末尾から ${pages} ページをディスクに書き出す`,
      note: `${why}書き終えたページはフラッシュリストから外れる。${
        isEmptied
          ? "フラッシュリストは空になる"
          : `フラッシュリストの末尾の LSN は ${trace.space.tail} に進み、ダーティーページは ${dirtyPages(trace.space)} ページになる`
      }。チェックポイントの LSN は、次にチェックポイントのスレッドが書くまで変わらない`,
      rules: [...rules, { rule: "checkpoint-advance" }],
      focus: ["cleaner", "lsn"],
    });
  }
  trace.end(
    pages === 0
      ? "書き出したページは無い"
      : `${pages} ページを書き出し、${isEmptied ? "フラッシュリストが空になった" : `フラッシュリストの末尾が ${mib(pages * STEP)} 進んだ`}`,
  );
}

function updateAverages(trace: Trace): void {
  const { pages, pageRate, lsnRate } = trace.space.cleaner;
  const next = averagesOf(trace.space);
  const seconds = Math.max(trace.space.clock - trace.space.cleaner.at, 1);
  const lsn = trace.space.lsn - trace.space.cleaner.lsn;
  setCleaner(trace, { ...next, lsn: trace.space.lsn, at: trace.space.clock, pages: 0 });
  trace.show({
    text: "書き出し速度と LSN の、2 つの平均を更新する",
    note: `前の更新から ${seconds} 秒の間に、${pages} ページを書き出し、LSN は ${lsn} 進んだ。書き出し速度の平均は (${pages} ÷ ${seconds} + ${pageRate}) ÷ 2 = ${next.pageRate}、LSN の平均は (${lsnRate} + ${lsn} ÷ ${seconds}) ÷ 2 = ${next.lsnRate} (どちらも小数点以下を切り捨てる)`,
    rules: [{ rule: "average-update" }],
    focus: ["cleaner"],
  });
}

function showRatios(trace: Trace, { ratio }: Target): void {
  const age = ageOf(trace.space);
  const isLow = age < AGE_FLOOR;
  trace.show({
    text: "redo ログの量とダーティーページ率から、I/O 容量に掛ける割合を求める",
    note: `年齢は、今の LSN ${trace.space.lsn} − フラッシュリストの末尾の LSN ${trace.space.tail} = ${age}。年齢の下限 ${AGE_FLOOR} ${
      isLow ? "未満なので、redo ログの量による割合は 0" : `以上なので、redo ログの量による割合は式から ${ratio.redo}`
    }。ダーティーページ率は ${dirtyRate(trace.space).toFixed(1)}% で、ダーティーページ率による割合は ${ratio.dirty}。大きい方の ${Math.max(ratio.redo, ratio.dirty)} を使う`,
    rules: [
      isLow ? { rule: "redo-ratio-zero", part: "rows.1" } : { rule: "redo-ratio" },
      { rule: "redo-age-floor" },
      { rule: "flush-ratio" },
    ],
    focus: ["cleaner", "lsn"],
  });
}

/** The target of a round that began a second after the one before. */
function decideTarget(trace: Trace): Target | undefined {
  const isStill = trace.space.lsn === trace.space.cleaner.lsn;
  updateAverages(trace);
  if (isStill) {
    trace.show({
      path: steps("target"),
      text: "目標のページ数を 0 にする",
      note: "2 つの平均を前に更新した周から、LSN が進んでいない。同期フラッシュの周でもない",
      rules: [{ rule: "target-inputs", part: "exceptions.2" }],
      focus: ["cleaner"],
    });
    return undefined;
  }
  const { cleaner } = trace.space;
  const target = targetOf(trace.space, cleaner);
  showRatios(trace, target);
  const ratio = Math.max(target.ratio.redo, target.ratio.dirty);
  trace.show({
    path: steps("target"),
    note: `LSN による見積もりは、フラッシュリストの末尾から LSN の平均 × 3 までの ${target.counted} ページを 3 で割った ${target.estimate} (1 未満なら 1)。目標は (${IO_CAPACITY} × ${ratio} ÷ 100 + ${cleaner.pageRate} + ${target.estimate}) ÷ 3 = ${target.pages} ページ (I/O 容量の上限 ${IO_CAPACITY_MAX} を超えない)`,
    rules: [{ rule: "flush-target" }, { rule: "lsn-estimate" }, { rule: "flush-target-cap" }],
    focus: ["cleaner"],
  });
  return target;
}

/** The target of a round of the sync flush, which writes no page from the limit on. */
function decideSyncTarget(trace: Trace, requested: number): { target: Target; limit: number } {
  const { lsnRate } = trace.space.cleaner;
  const limit = requested + lsnRate * 3;
  updateAverages(trace);
  const target = syncTargetOf(trace.space, limit);
  trace.show({
    path: steps("target"),
    note: `同期フラッシュの周なので、LSN による見積もりだけで決める。数える範囲は、要求する LSN ${requested} + 更新前の LSN の平均 ${lsnRate} × 3 = ${limit} まで。${target.counted} ページあるので、目標は ${target.pages} ページ (I/O 容量 ${IO_CAPACITY} を下回らない)`,
    rules: [{ rule: "sync-flush-target" }, { rule: "sync-flush" }],
    focus: ["cleaner", "lsn"],
  });
  return { target, limit };
}

function skipLru(trace: Trace): void {
  trace.show({
    path: steps("scan-lru", "handle-lru"),
    text: "LRU リストの末尾を見る",
    note: "このシミュレーションでは空きブロックが足りているので、LRU リストの末尾からは書き出さない",
    rules: [{ rule: "round-order" }],
    focus: ["cleaner"],
  });
}

/** Asks for the pages of the target, and writes those that the flush list has before the limit. */
function flush(trace: Trace, target?: Target, limit?: number): void {
  if (target === undefined || target.pages === 0) {
    trace.show({
      path: steps("flush-list"),
      note: "目標が 0 ページなので、フラッシュリストからは書き出さない",
      rules: [{ rule: "round-order" }],
      focus: ["cleaner"],
    });
    write(trace, 0, "");
    return;
  }
  const { asked, pages, ratio } = target;
  const dirty = dirtyPages(trace.space);
  const within = limit === undefined ? dirty : countBefore(trace.space, limit);
  const isByLsn = ratio.redo > BY_LSN_OVER;
  trace.show({
    path: steps("flush-list"),
    note: `redo ログの量による割合 ${ratio.redo} は ${BY_LSN_OVER} ${
      isByLsn ? "を超えるので、頼むページ数は LSN による見積もりを使う式で" : "以下なので、頼むページ数は目標 + 1 で"
    } ${asked} ページになる`,
    rules: [{ rule: isByLsn ? "request-pages-by-lsn" : "request-pages" }],
    focus: ["cleaner"],
  });
  const written = Math.min(asked, within);
  const why =
    written === asked
      ? ""
      : within < dirty
        ? `最初の変更の LSN が ${limit} 以上のページに達したので、頼んだ ${asked} ページに届かなくても止める。`
        : `フラッシュリストには ${dirty} ページしかない。`;
  setCleaner(trace, { pages: written });
  write(trace, written, why, limit === undefined ? [] : [{ rule: "sync-flush-target" }]);
}

function idleRound(trace: Trace, why: string): void {
  trace.show({
    path: steps("is-active:no"),
    note: `${why}前の 1 秒ごとの周より後に、変更も無かった`,
    rules: [{ rule: "idle-flush" }],
    focus: ["cleaner", "lsn"],
  });
  const limit = Math.floor((IO_CAPACITY * IDLE_PERCENT) / 100);
  trace.show({
    path: steps("is-idle-timed:yes", "idle-flush"),
    note: `目標の計算をせず、I/O 容量 ${IO_CAPACITY} × 遊んでいるときの割合 ${IDLE_PERCENT} ÷ 100 = ${limit} ページまで書き出す。フラッシュリストには ${dirtyPages(trace.space)} ページある`,
    rules: [{ rule: "idle-flush" }],
    focus: ["cleaner"],
  });
  write(trace, Math.min(limit, dirtyPages(trace.space)), "");
}

/** One round of the page cleaner: a second after the round before, or at once when that was one of the sync flush. */
export function cleanerRound(trace: Trace): void {
  const { cleaner, lsn } = trace.space;
  const isTimed = !cleaner.isSyncing;
  const isBusy = !isTimed || lsn !== cleaner.seen;
  trace.space = { ...trace.space, clock: trace.space.clock + (isTimed ? 1 : 0) };
  trace.show({
    path: steps("wait"),
    note: isTimed
      ? `1 秒待って周を始める。時計は ${trace.space.clock} 秒になる`
      : "前の周が同期フラッシュだったので、待たずに次の周を始める。時計は進まない",
    rules: [{ rule: isTimed ? "cleaner-interval" : "sync-flush" }],
    focus: ["cleaner"],
  });
  const requested = requestedLsn(trace.space);
  const isSync = requested !== undefined;
  // Only a round a second after the one before starts to look for the work of the server anew
  setCleaner(trace, { isSyncing: isSync, seen: isTimed ? lsn : cleaner.seen });
  const gap = `チェックポイントのスレッドと同じ式で求めた差 ${gapOf(trace.space)} は、同期の書き出しの境 ${SYNC} を${isSync ? "超えている" : "超えていない"}`;
  if (!isBusy && !isSync) {
    idleRound(trace, `${gap}ので、同期フラッシュの周ではない。`);
    return;
  }
  trace.show({
    path: steps("is-active:yes"),
    note: isSync
      ? `${gap}ので、同期フラッシュを行う。要求する LSN は ${requested}`
      : `${gap}ので、同期フラッシュの周ではない。${isTimed ? "前の 1 秒ごとの周より後に、変更があった" : "前の 1 秒ごとの周で、サーバーに処理があった"}`,
    rules: [{ rule: "sync-flush-gap" }, { rule: "sync-flush-bound" }, ...(isSync ? [{ rule: "sync-flush" }] : [])],
    focus: ["cleaner", "lsn"],
  });
  if (requested === undefined && !isTimed) {
    trace.show({
      path: steps("is-timed:no", "no-target"),
      note: "同期フラッシュが終わった後に待たずに始めた周で、前の 1 秒ごとの周から 1 秒たっていない。目標のページ数を計算しない",
      focus: ["cleaner"],
    });
    skipLru(trace);
    flush(trace);
    return;
  }
  trace.show({
    path: steps("is-timed:yes"),
    note: "LRU リストの末尾を見る前に、目標のページ数を決める",
    rules: [{ rule: "target-before-scan" }],
    focus: ["cleaner"],
  });
  if (requested === undefined) {
    const target = decideTarget(trace);
    skipLru(trace);
    flush(trace, target);
    return;
  }
  const { target, limit } = decideSyncTarget(trace, requested);
  skipLru(trace);
  flush(trace, target, limit);
}
