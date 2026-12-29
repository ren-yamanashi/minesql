import { visits } from "../../operate/simulate/trace";
import { blockOf, setBlock } from "../pool";
import { LSN_STEP } from "../scale";
import type { Trace } from "./trace";

const FLOW = "modify-page";
const steps = (...names: string[]) => visits(FLOW, ...names);

/** Changes the page of a block that the thread holds with an X latch. */
export function modify(trace: Trace, id: number): void {
  const { page, oldestLsn } = blockOf(trace.pool, id);
  const focus = { blocks: [id] };
  trace.show({
    path: steps("change"),
    note: `ブロック ${id} の上でページ ${page} を書き換える。データファイルにはまだ書かない`,
    focus,
  });
  const start = trace.pool.lsn;
  const end = start + LSN_STEP;
  trace.pool = { ...trace.pool, lsn: end };
  trace.show({
    path: steps("log"),
    note: `redo ログの LSN が ${start} から ${end} に進む。最新の変更の LSN の記録とフラッシュリストへの追加は、この後に行う`,
    rules: [{ rule: "record-after-redo-copy" }],
    focus: { ...focus, parts: ["redo"] },
  });
  trace.pool = setBlock(trace.pool, id, { newestLsn: end });
  trace.show({
    path: steps("update-lsn"),
    note: `ブロック ${id} の最新の変更の LSN は ${end} になる`,
    rules: [{ rule: "record-lsn" }],
    focus,
  });
  if (oldestLsn !== undefined) {
    trace.show({
      path: steps("is-first:no"),
      note: `すでにダーティーなので、最初の変更の LSN (${oldestLsn}) とフラッシュリストの中の位置は変わらない`,
      focus: { ...focus, parts: ["flush"] },
    });
    return;
  }
  trace.pool = { ...setBlock(trace.pool, id, { oldestLsn: start }), flush: [id, ...trace.pool.flush] };
  trace.show({
    path: steps("is-first:yes", "first"),
    note: `最初の変更の LSN は、この mini-transaction の開始 LSN の ${start} になる。ブロックはダーティーになる`,
    rules: [{ rule: "first-modification" }, { rule: "first-modification-lsn" }, { rule: "flush-list-head" }],
    focus: { ...focus, parts: ["flush"] },
  });
}
