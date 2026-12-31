import { visits } from "../../operate/simulate/trace";
import { blockOf, evict, isDirty } from "../pool";
import {
  AVERAGE_ROUNDS,
  CLEANER_DEPTH,
  DIRTY_HIGH,
  DIRTY_LOW,
  IDLE_PERCENT,
  IO_CAPACITY,
  IO_CAPACITY_MAX,
  LRU_MIN,
} from "../scale";
import type { Trace } from "./trace";
import { type Batch, endBatch, stackPage } from "./write";

const FLOW = "cleaner-round";
const steps = (...names: string[]) => visits(FLOW, ...names);

/** Whether the page cleaner goes on taking blocks from the tail of the LRU list. */
const goesOn = (trace: Trace): boolean => trace.pool.free.length < CLEANER_DEPTH && trace.pool.lru.length > LRU_MIN;

/** Writes the pages of the blocks, which come from the tail of the flush list, in batches. */
function writeFromFlushList(trace: Trace, ids: readonly number[], writtenBefore: number): void {
  const batch: Batch = { from: "flush", ids: [] };
  ids.forEach((id, at) => stackPage(trace, batch, id, writtenBefore + at > 0));
  endBatch(trace, batch);
}

/** Looks at the tail of the LRU list, and gives the number of pages it writes. With `isRead`, another thread reads the first of them meanwhile. */
function cleanLruTail(trace: Trace, isRead: boolean): number {
  const tail = trace.pool.lru.slice(-CLEANER_DEPTH).reverse();
  trace.show({
    path: steps("scan-lru"),
    note: `末尾の ${tail.length} 個を見る`,
    rules: [{ rule: "round-order" }, { rule: "lru-scan-depth" }],
    focus: { scanned: tail },
  });
  trace.show({
    path: steps("handle-lru"),
    note: goesOn(trace)
      ? `フリーリストが ${CLEANER_DEPTH} 個になるか、LRU リストが ${LRU_MIN} 個以下になるまで、末尾から順に空ける。書き出すブロックは、書き終えるまでフリーリストに数えない`
      : trace.pool.free.length >= CLEANER_DEPTH
        ? `フリーリストにもう ${trace.pool.free.length} 個あるので、LRU リストからは何も空けない`
        : `LRU リストが ${LRU_MIN} 個以下なので、何も空けない`,
    rules: [{ rule: "lru-scan-action" }, { rule: "lru-scan-stop" }],
    focus: { scanned: tail, parts: ["free"] },
  });
  const batch: Batch = { from: "lru", ids: [], isRead };
  let count = 0;
  for (const id of tail) {
    if (!goesOn(trace)) break;
    const block = blockOf(trace.pool, id);
    if (block.pins > 0) continue;
    if (isDirty(block)) {
      stackPage(trace, batch, id, count > 0);
      count += 1;
      continue;
    }
    trace.pool = evict(trace.pool, id, "free");
    trace.show({
      text: `クリーンなブロック ${id} をフリーリストへ戻す`,
      note: `ページ ${block.page} はディスクと同じ内容なので、書かずにブロックから外す。ページテーブルからも削除する`,
      rules: [{ rule: "lru-scan-action", part: "rows.クリーンなブロック" }, { rule: "free-removes-from-table" }],
      focus: { blocks: [id], parts: ["free", "table"] },
    });
  }
  endBatch(trace, batch);
  return count;
}

const rounded = (value: number): string => (Number.isInteger(value) ? `${value}` : value.toFixed(1));

/** Shows how the dirty pages decide the pages to write from the flush list, and gives that number. */
function targetOf(trace: Trace): number {
  const { flush, lru, free } = trace.pool;
  const rate = (flush.length * 100) / (lru.length + free.length + 1);
  const isLow = rate < DIRTY_LOW;
  const ratio = isLow ? 0 : Math.floor((rate * 100) / (DIRTY_HIGH + 1));
  trace.show({
    text: "ダーティーページ率から、I/O 容量に掛ける割合を求める",
    note: `フラッシュリストは ${flush.length} 個、LRU リストは ${lru.length} 個、フリーリストは ${free.length} 個なので、ダーティーページ率は ${flush.length} × 100 ÷ (${lru.length} + ${free.length} + 1) = ${rounded(rate)}%。${
      isLow
        ? `下限の ${DIRTY_LOW}% 未満なので、ダーティーページ率による割合は 0`
        : `下限の ${DIRTY_LOW}% 以上なので、ダーティーページ率による割合は ${rounded(rate)} × 100 ÷ ${DIRTY_HIGH + 1} の小数点以下を切り捨てた ${ratio}`
    }。このシミュレーションは redo ログの量による割合を 0 として扱うので、割合は ${ratio} になる`,
    rules: [
      { rule: "dirty-page-rate" },
      { rule: "dirty-ratio", part: isLow ? "cases.1" : "otherwise" },
      { rule: "flush-ratio" },
    ],
    focus: { parts: ["flush"] },
  });
  const byRatio = Math.floor((IO_CAPACITY * ratio) / 100);
  const pages = Math.min(Math.floor(byRatio / 3), IO_CAPACITY_MAX);
  trace.show({
    path: steps("target"),
    note: `I/O 容量 ${IO_CAPACITY} × 割合 ${ratio} ÷ 100 は、小数点以下を切り捨てて ${byRatio}。このシミュレーションは平均の書き出し速度と LSN による見積もりを 0 として扱うので、目標のページ数は (${byRatio} + 0 + 0) ÷ 3 の小数点以下を切り捨てた ${pages}。I/O 容量の上限の ${IO_CAPACITY_MAX} 以下なので、そのまま使う`,
    rules: [{ rule: "target-inputs" }, { rule: "flush-target" }, { rule: "flush-target-cap" }],
    focus: { parts: ["flush"] },
  });
  return pages;
}

/** Decides the pages to write from the flush list, which are none in the first such round and without a newer LSN. */
function decideTarget(trace: Trace): number {
  const { lsn, targetLsn } = trace.pool;
  trace.pool = { ...trace.pool, targetLsn: lsn };
  if (targetLsn !== undefined && targetLsn !== lsn) return targetOf(trace);
  const isFirst = targetLsn === undefined;
  trace.show({
    path: steps("target"),
    text: "目標のページ数を 0 にする",
    note: isFirst
      ? "ストレージエンジンの起動後、最初に目標のページ数を決める周なので、ダーティーページ率と redo ログの量からは計算しない"
      : `フラッシュリストへの追加が済んだ変更の LSN は ${lsn} で、前に目標のページ数を決めた周から進んでいない。このシミュレーションは平均を取る周の数を ${AVERAGE_ROUNDS} として扱うので、LSN を比べる相手の周 (2 つの平均を前に更新した周。まだ更新していなければ、最初に目標のページ数を決めた周) は、前に目標のページ数を決めた周になる。同期フラッシュは、このシミュレーションでは起きない`,
    rules: [{ rule: "target-inputs", part: isFirst ? "exceptions.1" : "exceptions.2" }],
    focus: { parts: ["flush"] },
  });
  return 0;
}

/** The blocks at the tail of the flush list that a target of one page or more asks the only instance to write. */
function askedOf(trace: Trace, target: number): number[] {
  const targets = target === 0 ? [] : trace.pool.flush.slice(-(target + 1)).reverse();
  const { length } = trace.pool.flush;
  trace.show({
    path: steps("flush-list"),
    note:
      target === 0
        ? "目標が 0 ページなので、フラッシュリストからは書き出さない"
        : `目標は ${target} ページで 1 以上なので、フラッシュリストから書き出す。バッファプールインスタンスは 1 つなので、頼むページ数は ${target} ÷ 1 + 1 = ${target + 1}。${
            length === 0
              ? "フラッシュリストは空なので、書き出すページは無い"
              : `フラッシュリストには ${length} ページあるので、最初の変更の LSN が一番古い側から ${targets.length} ページを書き出す`
          }`,
    rules: [{ rule: "round-order" }, ...(target === 0 ? [] : [{ rule: "request-pages" }])],
    focus: { blocks: targets, parts: ["flush"] },
  });
  return targets;
}

const TIMED = "前の 1 秒ごとの周から 1 秒たって始めた周なので、";

/** A round with work of the server: the pages to write, the tail of the LRU list, then the tail of the flush list. */
function activeRound(trace: Trace, isTimed: boolean, isRead: boolean): number {
  trace.show({ path: steps("is-active:yes"), note: "前の 1 秒ごとの周より後に、ページの読み込みか変更があった" });
  let target = 0;
  if (isTimed) {
    trace.show({
      path: steps("is-timed:yes"),
      note: `${TIMED}LRU リストの末尾を見る前に、目標のページ数を決める`,
      rules: [{ rule: "target-before-scan" }],
    });
    target = decideTarget(trace);
  } else {
    trace.show({ path: steps("is-timed:no"), note: "起こされて始めた周で、前の 1 秒ごとの周から 1 秒たっていない" });
    trace.show({
      path: steps("no-target"),
      note: "目標のページ数を計算しない。この周は、フラッシュリストからは書き出さない",
      rules: [{ rule: "woken-round" }],
    });
  }
  const fromLru = cleanLruTail(trace, isRead);
  const targets = askedOf(trace, target);
  writeFromFlushList(trace, targets, fromLru);
  return fromLru + targets.length;
}

/** A round without work of the server: the tail of the flush list alone, up to the I/O capacity. */
function idleRound(trace: Trace): number {
  trace.show({
    path: steps("is-active:no"),
    note: "前の 1 秒ごとの周より後に、ページの読み込みも変更も無かった。このシミュレーションは、この周をサーバーに処理がない周として扱う。LRU リストの末尾は見ず、目標のページ数も計算しない",
    rules: [{ rule: "idle-flush" }],
  });
  trace.show({
    path: steps("is-idle-timed:yes"),
    note: `${TIMED}フラッシュリストから書き出す`,
    rules: [{ rule: "woken-round" }],
  });
  const limit = Math.floor((IO_CAPACITY * IDLE_PERCENT) / 100);
  const targets = trace.pool.flush.slice(-limit).reverse();
  trace.show({
    path: steps("idle-flush"),
    note: `I/O 容量 ${IO_CAPACITY} × サーバーに処理がないときの書き出しの割合 ${IDLE_PERCENT} ÷ 100 = ${limit} ページまで書き出せる。${
      targets.length === 0
        ? "フラッシュリストは空なので、書き出すページは無い"
        : `フラッシュリストには ${trace.pool.flush.length} ページあるので、最初の変更の LSN が一番古い側から ${targets.length} ページを書き出す`
    }`,
    rules: [{ rule: "idle-flush" }, { rule: "cleaner-config", part: "rows.サーバーに処理がないときの書き出しの割合" }],
    focus: { blocks: targets, parts: ["flush"] },
  });
  writeFromFlushList(trace, targets, 0);
  return targets.length;
}

/** One round of the page cleaner: a second after the round before, or sooner when a thread without a free block woke it. With `isRead`, another thread reads a page that the round writes from the tail of the LRU list. */
export function cleanerRound(trace: Trace, isTimed: boolean, isRead = false): void {
  const { isActive } = trace.pool;
  if (isTimed) {
    trace.pool = { ...trace.pool, clock: trace.pool.clock + 1, isActive: false, isWoken: false };
    trace.show({
      path: steps("wait"),
      note: `時計が ${trace.pool.clock} 秒になる`,
      rules: [{ rule: "cleaner-interval" }],
    });
  } else {
    // Only a round a second after the one before starts to count the work of the server anew
    trace.pool = { ...trace.pool, isWoken: false };
    trace.show({
      path: steps("wait"),
      note: "空きブロックを待つスレッドに起こされたので、前の 1 秒ごとの周から 1 秒たつ前に、次の 1 周を始める。時計は進まない",
      rules: [{ rule: "cleaner-wake" }],
    });
  }
  // A thread that wakes the page cleaner asked for a page, so a woken round has work of the server
  const count = isActive || !isTimed ? activeRound(trace, isTimed, isRead) : idleRound(trace);
  const last = trace.frames.at(-1);
  if (last !== undefined) last.result = count === 0 ? "書き出したページは無い" : `${count} ページを書き出した`;
}
