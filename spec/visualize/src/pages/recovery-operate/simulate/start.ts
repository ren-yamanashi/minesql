import { visits } from "../../operate/simulate/trace";
import { TRANSACTIONS } from "../scale";
import {
  dirtyPages,
  type Disk,
  endOf,
  historyOf,
  inState,
  type Memory,
  type PageId,
  seenPage,
  type Transaction,
  type TransactionState,
  undoOf,
  undoPageOf,
  type UndoState,
} from "../server";
import { applyRedo, collect, repair } from "./apply";
import { namesOf } from "./redo";
import { Trace } from "./trace";
import { writePages } from "./write";

const RESTORED: Record<UndoState, TransactionState> = { unused: "idle", active: "restored", kept: "ended" };

function judge(trace: Trace): boolean {
  const { checkpoint, flushLsn, redo } = trace.disk;
  const after = redo.filter((record) => endOf(record) > checkpoint).length;
  const isNeeded = checkpoint !== flushLsn || after > 0;
  trace.show({
    path: visits("startup", "judge"),
    note: "正常に終了した後の起動でも、redo ログは読む",
    rules: ["read-redo-every-startup"],
    focus: { parts: ["checkpoint", "redo"] },
  });
  const lsns = `チェックポイントの LSN は ${checkpoint}、フラッシュ LSN は ${flushLsn}`;
  const records =
    after === 0
      ? "チェックポイントより後の redo ログレコードは無い"
      : `チェックポイントより後に、redo ログレコードが ${after} 個ある`;
  trace.show({
    path: visits("startup", `is-needed:${isNeeded ? "yes" : "no"}`),
    text: isNeeded ? "クラッシュリカバリが要ると判定する" : "クラッシュリカバリは要らないと判定する",
    note: `${lsns}。${records}`,
    rules: ["recovery-needed"],
    focus: { parts: ["checkpoint", "flush-lsn", "redo"] },
  });
  return isNeeded;
}

function restore(trace: Trace): void {
  const undoPages = TRANSACTIONS.map(undoPageOf);
  const pages: Memory["pages"] = { ...trace.memory.pages };
  for (const id of [...undoPages, "header"] satisfies PageId[]) pages[id] = seenPage(trace.server, id);
  const transactions = TRANSACTIONS.map((id): Transaction => ({ id, state: RESTORED[undoOf(trace.server, id).state] }));
  trace.setMemory({ pages, transactions });
  const restored = inState(trace.memory, "restored");
  trace.show({
    path: visits("startup", "restore"),
    note:
      restored.length === 0
        ? "状態が ACTIVE の undo ログは無いので、作り直すトランザクションは無い"
        : `undo ログの状態が ACTIVE の${namesOf(restored)} を、進行中として作り直す。変えた行は、ほかのトランザクションから守られる`,
    rules: ["restore-from-undo", "restored-state", ...(restored.length === 0 ? [] : ["implicit-lock"])],
    focus: { pages: undoPages, transactions: restored },
  });
}

/** Carries out a startup up to the start of the background threads, from nothing but what is on the disk. */
export function startUp(disk: Disk): Trace {
  const trace = new Trace({ disk, memory: { log: [], pages: {}, transactions: [], copies: disk.copies } });
  trace.show({
    path: visits("startup", "start", "discover", "open-system"),
    note: "ダブルライトファイルのコピーも、メモリに読む。バッファプールは空から始まる",
    rules: ["load-copies"],
    focus: { parts: ["flush-lsn", "copies", "work"] },
  });
  const isNeeded = judge(trace);
  if (isNeeded) {
    trace.show({
      path: visits("startup", "repair-apply"),
      note: "ディスクのページと redo ログだけを使って、止まる直前のページを作り直す",
      rules: ["prepare-on-needed"],
    });
    repair(trace);
    collect(trace);
    applyRedo(trace);
  }
  const dirty = dirtyPages(trace.memory);
  const path = visits("startup", "flush-save");
  if (dirty.length === 0)
    trace.show({ path, text: "ダーティーページを書き出す", note: "書き出すダーティーページは無い" });
  else writePages(trace, dirty, path);
  trace.setMemory({ copies: undefined, hash: undefined });
  restore(trace);
  trace.show({
    path: visits(
      "startup",
      "return",
      "instruct-dictionary-recovery",
      "rollback-dictionary",
      "instruct-post-recovery",
      "replay-ddl",
    ),
    text: "ディクショナリのリカバリと、DDL ログの再生",
    note: "このシミュレーションでは、どちらにも該当するものが無い",
    rules: ["replay-ddl-first"],
  });
  const restored = inState(trace.memory, "restored");
  const history = historyOf(trace.server).length;
  trace.show({
    path: visits("startup", "start-background"),
    note: `${
      restored.length === 0
        ? "戻すトランザクションは無い"
        : `${namesOf(restored)} は、接続を受け付けた後もバックグラウンドで戻す`
    }。${history === 0 ? "History List は空" : `パージは、History List に残っている ${history} 個の undo ログから続く`}`,
    rules: ["rollback-rest-background", "purge-start"],
    focus: { pages: ["header"], transactions: restored },
  });
  return trace;
}
