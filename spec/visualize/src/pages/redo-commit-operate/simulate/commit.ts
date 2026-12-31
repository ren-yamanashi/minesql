import { visits } from "../../operate/simulate/trace";
import {
  addToFlushList,
  copy,
  endOf,
  eventOf,
  type Mtr,
  pageOf,
  passesBlock,
  reserve,
  setTransaction,
  startOf,
} from "../log";
import type { TransactionId } from "../scale";
import { PAST } from "./change";
import type { Trace } from "./trace";

const steps = (...names: string[]) => visits("commit-wait", ...names);

/** Records the commit in the undo log, and then waits for the synchronization up to its end LSN. */
export function commit(trace: Trace, id: TransactionId): void {
  const page = pageOf(id, "commit");
  const reserved = reserve(trace.log, id, "commit");
  const mtr = reserved.mtrs.at(-1) as Mtr;
  const end = endOf(mtr);
  trace.log = addToFlushList(copy(reserved, mtr), page, mtr);
  trace.show({
    path: visits("mini-transaction-commit", "modify", "reserve", "copy", "add-to-flush-list", "release"),
    text: "undo ログの状態を書き換えて、コミットを記録する",
    note: `${page} を書き換える mini-transaction をコミットする。redo ログレコードは LSN ${startOf(mtr)} から ${end} に入る${passesBlock(mtr) ? PAST : ""}。終了 LSN の ${end} が、このトランザクションの待つ LSN になる。${page} はすでにダーティーなので、フラッシュリストの中の位置は変わらず、最新の変更の LSN が ${end} になる`,
    rules: [
      { rule: "reserve-on-commit" },
      { rule: "copy-on-commit" },
      { rule: "newest-modification-lsn" },
      ...(passesBlock(mtr) ? [{ rule: "lsn-in-data-part" }] : []),
    ],
    focus: { transactions: [id], parts: ["log-buffer", "flush-list"] },
  });
  trace.log = setTransaction(trace.log, id, { state: "waiting", commitLsn: end });
  trace.show({
    path: steps("wake", "written:no", "wake-writer"),
    text: "同期を要求する",
    note: `書き込みが済んだ LSN は ${trace.log.written} で、${end} に届いていない。同期のスレッドと書き込みのスレッドを起こす`,
    rules: [{ rule: "commit-waits-sync" }, { rule: "commit-always-syncs" }],
    focus: { transactions: [id] },
  });
  trace.show({
    path: steps("decide-limit", "spin", "reached:no"),
    text: "スピンして、同期が済んだ LSN を確かめる",
    note: `眠る前に、CPU を手放さずに上限回数まで確かめる。同期が済んだ LSN は ${trace.log.synced} のままで、${end} に届かない`,
    rules: [{ rule: "spin-limit" }, { rule: "sync-time-average" }],
    focus: { transactions: [id] },
  });
  trace.show({
    path: steps("sleep"),
    note: `${eventOf(end)} 番の待ちのイベントで眠る。書き込みのスレッドと同期のスレッドが進むと、起こされる`,
    rules: [{ rule: "wait-event-index" }, { rule: "sleep-time" }],
    focus: { transactions: [id] },
    result: `トランザクション ${id} は、LSN ${end} までの同期を待っている。コミットの完了はまだ返していない`,
  });
}
