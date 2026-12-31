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
import { limitOf, settings } from "../../redo-questions/spin/limit";
import { ruleOf } from "../model-text";
import { DEFAULT_LOAD, type Load, type TransactionId } from "../scale";
import { PAST } from "./change";
import type { Trace } from "./trace";

const steps = (...names: string[]) => visits("commit-wait", ...names);

function slowFrom(): number {
  const quantity = ruleOf("sync-time-average")?.quantities?.find(({ subject }) => subject === "同期にかかる平均の時間");
  if (typeof quantity?.value !== "number") throw new Error("no quantity: sync-time-average");
  return quantity.value;
}

/** The average time of a synchronization, in microseconds, from which a thread does not spin. */
const SLOW = slowFrom();

/** The limit of the spins of a thread that commits under the load. */
export function spinLimitOf({ usage, sync }: Load): number {
  return sync >= SLOW ? 0 : limitOf(usage / settings.cores);
}

/** Which condition of the specification decides the limit of the spins under the load. */
function reasonOf({ usage, sync }: Load): string {
  const { low, high, cores } = settings;
  const all = usage / cores;
  if (sync >= SLOW) return `同期にかかる平均の時間が ${SLOW} マイクロ秒以上なので`;
  if (usage < low) return `使用率(1 コア) が下限の ${low} % より小さいので`;
  if (all >= high) return `使用率(全コア) が上限の ${high} % 以上なので`;
  if (all >= high / 2) return `使用率(全コア) が上限の半分の ${high / 2} % 以上なので`;
  return `使用率(全コア) が上限の半分の ${high / 2} % より小さいので`;
}

/** Records the commit in the undo log, and then waits for the synchronization up to its end LSN. */
export function commit(trace: Trace, id: TransactionId, load: Load = DEFAULT_LOAD): void {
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
  const { spins, low, high, cores } = settings;
  const limit = spinLimitOf(load);
  trace.show({
    text: "CPU の使用率と、同期にかかる平均の時間を読む",
    note: `コミットするスレッドは、2 つの値を自分では測らない。マスタースレッドが測った使用率(1 コア) は ${load.usage} % で、コアの数の ${cores} で割った使用率(全コア) は ${load.usage / cores} %。同期のスレッドが測った、同期にかかる平均の時間は ${load.sync} マイクロ秒`,
    rules: [{ rule: "cpu-usage-interval" }, { rule: "cpu-usage" }],
    focus: { transactions: [id] },
  });
  trace.show({
    path: steps("decide-limit"),
    note: `${reasonOf(load)}、上限回数は ${limit} 回になる。設定は既定の値で、スピンの回数が ${spins} 回、使用率(1 コア) の下限が ${low} %、使用率(全コア) の上限が ${high} %。同期の時間の上限は ${SLOW} マイクロ秒`,
    rules: [{ rule: "spin-limit" }, { rule: "sync-time-average" }, { rule: "wait-config" }],
    focus: { transactions: [id] },
  });
  trace.show({
    path: steps("spin", "reached:no"),
    text: limit === 0 ? "上限回数が 0 なので、スピンしない" : "スピンして、同期が済んだ LSN を確かめる",
    note:
      limit === 0
        ? `同期が済んだ LSN は ${trace.log.synced} で、${end} に届いていない。すぐに待ちのイベントで眠る`
        : `眠る前に、CPU を手放さずに ${limit} 回まで確かめる。同期が済んだ LSN は ${trace.log.synced} のままで、${end} に届かない`,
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
