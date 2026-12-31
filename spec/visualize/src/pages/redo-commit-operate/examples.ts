import { type Log, startLog } from "./log";
import { LOADS, type TransactionId } from "./scale";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; log: Log; operation: Operation };

const change = (by: TransactionId): Operation => ({ kind: "change", by });
const reserve = (by: TransactionId): Operation => ({ kind: "reserve", by });
const commit = (by: TransactionId): Operation => ({ kind: "commit", by });
const [write, flush]: Operation[] = [{ kind: "write" }, { kind: "flush" }];

const from = (...operations: Operation[]): Log => after(startLog(), operations);

/** T1 has its commit back, that of T2 is written and not synchronized, and T3 has a change in the log buffer only. */
const spread = from(change(1), commit(1), write, flush, change(2), commit(2), write, change(3));

export const examples: readonly Example[] = [
  { title: "変更の redo ログを、ログバッファにコピーする", log: startLog(), operation: change(1) },
  { title: "ダーティーページをもう 1 度変更する", log: from(change(1)), operation: change(1) },
  { title: "コミットして、同期を待つ", log: from(change(1)), operation: commit(1) },
  {
    title: "CPU がほとんど使われていないときにコミットする",
    log: from(change(1)),
    operation: { kind: "commit", by: 1, load: LOADS[2] },
  },
  {
    title: "同期が遅いときにコミットする",
    log: from(change(1)),
    operation: { kind: "commit", by: 1, load: LOADS[4] },
  },
  {
    title: "2 つのコミットを 1 回で同期する (グループコミット)",
    log: from(change(1), change(2), commit(1), commit(2), write),
    operation: flush,
  },
  {
    title: "コピーしていない隙間の手前までを書く",
    log: from(change(1), reserve(2), change(3), commit(3)),
    operation: write,
  },
  { title: "フラッシュリストに入る順が前後する", log: from(reserve(1), change(2)), operation: { kind: "copy", by: 1 } },
  { title: "サーバーだけがクラッシュする", log: spread, operation: { kind: "crash", what: "server" } },
  { title: "OS ごとクラッシュする", log: spread, operation: { kind: "crash", what: "os" } },
];
