import { visits } from "../../operate/simulate/trace";
import { blockOf, isOld, moveToHead, setBlock } from "../pool";
import { MOVE_AFTER, OLD_SECONDS } from "../scale";
import type { Trace } from "./trace";

const steps = (...names: string[]) => visits("request-page", ...names);

/** Moves the block in the LRU list as an access to it does. `isByOther` is set where another thread accesses it. */
export function touch(trace: Trace, id: number, isByOther = false): void {
  const { accessedAt, evictionsAtHead } = blockOf(trace.pool, id);
  const { clock, evictions } = trace.pool;
  if (accessedAt === undefined) trace.pool = setBlock(trace.pool, id, { accessedAt: clock });
  const shown = { focus: { blocks: [id] }, ...(isByOther && { isByOther }) };
  if (evictions === 0) {
    trace.show({
      path: steps("is-evicted:no"),
      note: "追い出しがまだ 1 度も起きていないので、ブロックを LRU リストの中で動かさない",
      rules: isOld(trace.pool, id) ? [{ rule: "promote-old", part: "rows.1" }] : undefined,
      ...shown,
    });
    return;
  }
  if (!isOld(trace.pool, id)) {
    trace.show({ path: steps("is-evicted:yes", "is-old:no"), note: "Old Sublist のブロックではない", ...shown });
    const since = evictions - evictionsAtHead;
    if (since < MOVE_AFTER || trace.pool.lru[0] === id) return;
    trace.pool = moveToHead(trace.pool, id);
    trace.show({
      text: "New Sublist のブロックを先頭へ動かす",
      note: `このブロックを前に先頭へ動かしてから、${since} 回の追い出しが起きている`,
      rules: [{ rule: "move-new", part: "rows.1" }, { rule: "evictions-since-move" }],
      ...shown,
    });
    return;
  }
  const waited = accessedAt === undefined ? 0 : clock - accessedAt;
  if (waited < OLD_SECONDS) {
    trace.show({
      path: steps("is-evicted:yes", "is-old:no"),
      note:
        accessedAt === undefined
          ? "今が最初のアクセスなので、時刻を記録するだけで昇格させない"
          : `最初のアクセスから ${waited} 秒しかたっていないので、昇格させない。走査による続けての読み取りを、昇格から除くためである`,
      rules: [{ rule: "promote-old", part: "rows.3" }],
      ...shown,
    });
    return;
  }
  trace.show({
    path: steps("is-evicted:yes", "is-old:yes"),
    note: `最初のアクセス (${accessedAt} 秒) から ${waited} 秒たっている`,
    rules: [{ rule: "promote-old", part: "rows.2" }],
    ...shown,
  });
  trace.pool = moveToHead(trace.pool, id);
  trace.show({
    path: steps("promote"),
    note: "LRU リストの長さは変わらないので、New Sublist の末尾のブロックが Old Sublist に入る",
    ...shown,
  });
}
