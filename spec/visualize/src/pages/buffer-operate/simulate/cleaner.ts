import { visits } from "../../operate/simulate/trace";
import { blockOf, evict, isDirty } from "../pool";
import { CLEANER_DEPTH, LRU_MIN, TARGET } from "../scale";
import type { Trace } from "./trace";
import { writePage } from "./write";

const FLOW = "cleaner-round";
const steps = (...names: string[]) => visits(FLOW, ...names);

/** Whether the page cleaner goes on taking blocks from the tail of the LRU list. */
const goesOn = (trace: Trace): boolean => trace.pool.free.length < CLEANER_DEPTH && trace.pool.lru.length > LRU_MIN;

/** One round of the page cleaner: the tail of the LRU list, then the tail of the flush list. */
export function cleanerRound(trace: Trace): void {
  trace.pool = { ...trace.pool, clock: trace.pool.clock + 1 };
  trace.show({
    path: steps("wait"),
    note: `時計が ${trace.pool.clock} 秒になる`,
    rules: [{ rule: "cleaner-interval" }],
  });
  const tail = trace.pool.lru.slice(-CLEANER_DEPTH).reverse();
  trace.show({
    path: steps("scan-lru"),
    note: `末尾の ${tail.length} 個を見る`,
    rules: [{ rule: "round-order" }, { rule: "lru-scan-depth" }],
    focus: { scanned: tail },
  });
  let count = 0;
  trace.show({
    path: steps("handle-lru"),
    note: goesOn(trace)
      ? `フリーリストが ${CLEANER_DEPTH} 個になるか、LRU リストが ${LRU_MIN} 個以下になるまで、末尾から順に空ける`
      : trace.pool.free.length >= CLEANER_DEPTH
        ? `フリーリストにもう ${trace.pool.free.length} 個あるので、LRU リストからは何も空けない`
        : `LRU リストが ${LRU_MIN} 個以下なので、何も空けない`,
    rules: [{ rule: "lru-scan-action" }, { rule: "lru-scan-stop" }],
    focus: { scanned: tail, parts: ["free"] },
  });
  for (const id of tail) {
    if (!goesOn(trace)) break;
    const block = blockOf(trace.pool, id);
    if (block.pins > 0) continue;
    if (isDirty(block)) {
      writePage(trace, id, "lru", count > 0);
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
  trace.show({
    path: steps("target"),
    note: `このシミュレーションでは、目標を ${TARGET} ページに固定している`,
    rules: [{ rule: "flush-target" }],
    focus: { parts: ["flush"] },
  });
  const targets = trace.pool.flush.slice(-TARGET).reverse();
  trace.show({
    path: steps("flush-list"),
    note:
      targets.length === 0
        ? "フラッシュリストは空なので、書き出すページは無い"
        : `最初の変更の LSN が一番古い側から、${targets.length} ページを書き出す`,
    focus: { blocks: targets, parts: ["flush"] },
    result: targets.length + count === 0 ? "書き出したページは無い" : undefined,
  });
  for (const id of targets) {
    writePage(trace, id, "flush", count > 0);
    count += 1;
  }
  const last = trace.frames.at(-1);
  if (last !== undefined && count > 0) last.result = `${count} ページを書き出した`;
}
