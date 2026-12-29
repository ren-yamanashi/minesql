import { visits } from "../../operate/simulate/trace";
import { copiedLsn, currentLsn, eventOf, setTransaction, type Transaction } from "../log";
import type { Trace } from "./trace";

const WRITE_SYNC = visits("mini-transaction-commit", "write-sync");

const namesOf = (transactions: readonly Transaction[]): string =>
  `トランザクション ${transactions.map(({ id }) => id).join("、")}`;

/** The writer writes the log buffer to the buffer of the OS, up to the first gap. */
export function write(trace: Trace): void {
  const { written } = trace.log;
  const copied = copiedLsn(trace.log);
  const hasGap = copied < currentLsn(trace.log);
  const gap = `LSN ${copied} からの領域がまだコピーされていないので、その後ろはコピーし終えていても書かない`;
  if (copied === written) {
    trace.show({
      text: "書き込みのスレッドには、書く分が無い",
      note: hasGap ? gap : "コピーし終えた redo ログレコードは、すべて書き込みが済んでいる",
      rules: [{ rule: "write-contiguous" }],
      focus: { parts: ["log-buffer"] },
      result: `書き込みが済んだ LSN は ${written} のまま`,
    });
    return;
  }
  trace.log = { ...trace.log, written: copied };
  trace.show({
    path: WRITE_SYNC,
    text: "書き込みのスレッドが、ログバッファから OS のバッファへ書く",
    note: `LSN ${written} から ${copied} までを書く。${hasGap ? gap : "ディスクにはまだ同期していない"}`,
    rules: [{ rule: "write-contiguous" }, { rule: "always-background-threads" }],
    focus: { parts: ["log-buffer", "os-buffer"] },
    result: `書き込みが済んだ LSN が ${copied} になった`,
  });
}

/** The flusher synchronizes what is written, and the threads that wait for it wake up. */
export function flush(trace: Trace): void {
  const { synced, written } = trace.log;
  if (synced === written) {
    trace.show({
      text: "同期のスレッドには、同期する分が無い",
      note: "書き込みが済んだ分は、すべて同期が済んでいる",
      focus: { parts: ["os-buffer"] },
      result: `同期が済んだ LSN は ${synced} のまま`,
    });
    return;
  }
  trace.log = { ...trace.log, synced: written };
  trace.show({
    path: WRITE_SYNC,
    text: "同期のスレッドが、OS のバッファからディスクへ同期する",
    note: `LSN ${synced} から ${written} までを、1 回の同期でディスクに届ける`,
    focus: { parts: ["os-buffer", "disk"] },
  });
  notify(trace, eventOf(synced + 1), eventOf(written));
}

function notify(trace: Trace, first: number, last: number): void {
  const { synced, transactions } = trace.log;
  const waiting = transactions.filter(({ state }) => state === "waiting");
  const woken = waiting.filter(({ commitLsn = 0 }) => eventOf(commitLsn) >= first && eventOf(commitLsn) <= last);
  const done = woken.filter(({ commitLsn = 0 }) => commitLsn <= synced);
  const early = woken.filter((one) => !done.includes(one));
  const isOne = first === last;
  const who = isOne ? "同期のスレッド" : "同期の通知のスレッド";
  const events = isOne ? `${first} 番の待ちのイベント` : `${first} 番から ${last} 番までの待ちのイベント`;
  const isLast = woken.length === 0;
  trace.show({
    text: `${who}が、同期が済んだことを知らせる`,
    note: `同期が済んだ LSN の進みは、${events}に${isOne ? "収まる" : "またがる"}。${isLast ? `${isOne ? "この" : "これらの"}イベントで眠っているスレッドはいない` : `${namesOf(woken)} が起きる`}`,
    rules: [{ rule: "woken-by-notifier" }, { rule: isOne ? "notify-by-flusher" : "notify-up-to-synced" }],
    focus: { transactions: woken.map(({ id }) => id) },
    result: isLast ? `同期が済んだ LSN が ${synced} になった` : undefined,
  });
  if (early.length > 0) {
    trace.show({
      path: visits("commit-wait", "sleep"),
      text: `${namesOf(early)} は、もう 1 度眠る`,
      note: `待っている LSN に、同期が済んだ LSN の ${synced} がまだ届いていない`,
      rules: [{ rule: "sleep-time" }],
      focus: { transactions: early.map(({ id }) => id) },
      result:
        done.length === 0
          ? `同期が済んだ LSN が ${synced} になった。コミットの完了を返したトランザクションは無い`
          : undefined,
    });
  }
  if (done.length === 0) return;
  trace.log = done.reduce((log, { id }) => setTransaction(log, id, { state: "committed" }), trace.log);
  const isGroup = done.length > 1;
  trace.show({
    path: visits("commit-wait", "sleep"),
    text: `${namesOf(done)} が、コミットの完了を返す`,
    note: `同期が済んだ LSN の ${synced} が、待っている LSN に届いた${isGroup ? `。${done.length} つのコミットが、1 回の同期で済んだ` : ""}`,
    rules: [{ rule: "commit-waits-sync" }, ...(isGroup ? [{ rule: "group-commit" }] : [])],
    focus: { transactions: done.map(({ id }) => id) },
    result: `${namesOf(done)} が、コミットの完了を返した`,
  });
}
