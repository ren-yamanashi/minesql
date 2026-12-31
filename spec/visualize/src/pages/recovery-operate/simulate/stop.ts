import { visits } from "../../operate/simulate/trace";
import {
  currentLsn,
  dirtyPages,
  filePageThen,
  historyOf,
  inState,
  type PageId,
  pageThen,
  type Setting,
  type Stop,
  syncedLsn,
} from "../server";
import { commitMtr, namesOf, sync } from "./redo";
import { nextRestored, rollBack } from "./rollback";
import type { Trace } from "./trace";
import { tearPage, writePages } from "./write";

/** Takes away all that is in the memory. */
function stopServer(trace: Trace, how: Stop["how"]): void {
  // A server that started without a look at the undo logs still has the stop before it, which the next startup reports
  const { transactions } = trace.server.stop ?? trace.memory;
  trace.server = { disk: trace.disk, stop: { how, transactions } };
}

export function crash(trace: Trace): string {
  const lsn = syncedLsn(trace.disk);
  stopServer(trace, "crash");
  trace.show({
    text: "サーバーが止まり、メモリにあったものが消える",
    note: "ログバッファ、バッファプール、トランザクションの状態が消える。ディスクにあるものは、そのまま残る",
    focus: { parts: ["redo"] },
  });
  return `残った redo ログは、LSN ${lsn} まで`;
}

export function crashInWrite(trace: Trace, page: PageId): string {
  tearPage(trace, page);
  stopServer(trace, "torn");
  trace.show({
    text: `${pageThen(page, "を")}データファイルに書いている途中で、サーバーが止まる`,
    note: "ページの前の部分だけが新しくなり、チェックサムが合わない破損したページになる。メモリにあったものは消える",
    focus: { files: [page] },
  });
  return `${filePageThen(page, "は")}破損した。ダブルライトファイルには、正しいコピーがある`;
}

/** Closes the connections, which rolls back their transactions. */
function closeConnections(trace: Trace): void {
  if (inState(trace.memory, "waiting").length > 0) {
    const returned = sync(trace, currentLsn(trace.disk, trace.memory));
    trace.show({
      text: `${namesOf(returned)} のコミットが、完了を返すのを待つ`,
      note: "接続を閉じる前に、処理の途中のコミットを終える",
      rules: ["commit-waits-sync"],
      focus: { transactions: returned, parts: ["redo", "log"] },
    });
  }
  const active = inState(trace.memory, "active");
  trace.show({
    text: "接続を閉じる",
    note:
      active.length === 0
        ? "進行中のトランザクションは無い"
        : `接続が切れるので、進行中の${namesOf(active)} をロールバックする`,
    focus: { transactions: active },
  });
  for (const id of active) rollBack(trace, id);
}

function endRestored(trace: Trace, setting: Setting): void {
  const left = inState(trace.memory, "restored");
  const isWaited = setting === 0;
  trace.show({
    path: isWaited
      ? visits("shutdown", "is-setting-0-for-rollback:yes", "wait-rollback")
      : visits("shutdown", "is-setting-0-for-rollback:no", "stop-rollback"),
    note:
      left.length === 0
        ? "起動で復元したトランザクションは、残っていない"
        : `${namesOf(left)} が残っている。${isWaited ? "すべて戻し終えるまで待つ" : "戻さずに、次の起動に残す"}`,
    rules: isWaited ? ["shutdown-by-setting"] : ["shutdown-by-setting", "rollback-stops-at-shutdown"],
    focus: { transactions: left },
  });
  if (!isWaited) return;
  for (let id = nextRestored(trace); id !== undefined; id = nextRestored(trace)) rollBack(trace, id);
}

function endPurge(trace: Trace, setting: Setting): void {
  const history = historyOf(trace.server);
  if (setting === 0) {
    for (let left = history; left.length > 0; left = left.slice(0, -1)) {
      const oldest = left[left.length - 1];
      commitMtr(trace, oldest, [{ page: "header", change: { kind: "history", to: left.slice(0, -1) } }]);
    }
  }
  trace.show({
    path:
      setting === 0
        ? visits("shutdown", "stop-statistics", "is-setting-0-for-purge:yes", "purge-all", "stop-purge")
        : visits("shutdown", "stop-statistics", "is-setting-0-for-purge:no", "stop-purge"),
    text: setting === 0 ? "History List が空になるまでパージして、パージを止める" : undefined,
    note:
      history.length === 0
        ? "History List は、もう空になっている"
        : `History List にあった undo ログは ${history.length} つ。${setting === 0 ? "古いものから外す" : "次の起動に残す"}`,
    focus: { pages: ["header"] },
  });
}

function endOnDisk(trace: Trace, setting: Setting): void {
  if (setting === 2) {
    sync(trace, currentLsn(trace.disk, trace.memory));
    trace.show({
      path: visits("shutdown", "is-setting-2-for-flush:yes", "no-flush", "is-setting-0-or-1:no", "redo-only"),
      note: "ダーティーページは、書き出さないまま消える。次の起動は、redo ログから作り直す",
      rules: ["shutdown-by-setting", "recovery-after-setting-2"],
      focus: { parts: ["redo", "log", "flush-lsn"] },
    });
    return;
  }
  const flush = visits("shutdown", "is-setting-2-for-flush:no", "flush-all");
  const dirty = dirtyPages(trace.memory);
  if (dirty.length > 0) writePages(trace, dirty, flush);
  else trace.show({ path: flush, note: "ダーティーページは無い" });
  const lsn = currentLsn(trace.disk, trace.memory);
  trace.setDisk({ checkpoint: lsn });
  trace.show({
    path: visits("shutdown", "is-setting-0-or-1:yes", "checkpoint"),
    note: `ダーティーページが無いので、今の LSN ${lsn} にできる`,
    focus: { parts: ["checkpoint"] },
  });
  trace.setDisk({ flushLsn: lsn });
  trace.show({
    path: visits("shutdown", "flush-lsn"),
    note: `チェックポイントの LSN とフラッシュ LSN が、どちらも ${lsn} になる。次の起動は、この 2 つが同じことを見る`,
    focus: { parts: ["checkpoint", "flush-lsn"] },
  });
}

export function shutdown(trace: Trace, setting: Setting): string {
  closeConnections(trace);
  endRestored(trace, setting);
  endPurge(trace, setting);
  endOnDisk(trace, setting);
  const left = inState(trace.memory, "restored");
  const history = historyOf(trace.server);
  stopServer(trace, setting);
  trace.show({ text: "サーバーが止まる", note: "メモリにあったものは消え、ディスクにあるものだけが残る" });
  const rest = [
    ...(left.length === 0 ? [] : [`戻していない ${namesOf(left)}`]),
    ...(history.length === 0 ? [] : [`History List の ${history.length} つの undo ログ`]),
  ];
  return rest.length === 0 ? "次の起動に残した仕事は無い" : `次の起動に残したもの: ${rest.join("、")}`;
}
