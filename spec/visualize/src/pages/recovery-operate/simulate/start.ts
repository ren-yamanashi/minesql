import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { TRANSACTIONS } from "../scale";
import {
  dirtyPages,
  type Disk,
  endOf,
  type ForceLevel,
  historyOf,
  inState,
  type Memory,
  type PageId,
  runsBackground,
  seenPage,
  type Transaction,
  type TransactionState,
  undoOf,
  undoPageOf,
  type UndoState,
} from "../server";
import { applyRedo, repair } from "./apply";
import { namesOf } from "./redo";
import { LIMITS_FROM_1, Trace } from "./trace";
import { writePages } from "./write";

const RESTORED: Record<UndoState, TransactionState> = { unused: "idle", active: "restored", kept: "ended" };

const effectsOf = (level: ForceLevel): RuleRef => ({ rule: "force-level-effects", part: `rows.${level}` });

/** Why the startup leaves a step out, which the levels from `from` on and a read-only startup do. */
const reasonOf = ({ force }: Memory, from: ForceLevel): string =>
  force >= from ? `リカバリを強制する段階が ${force} なので` : "読み取り専用の起動なので";

function begin(trace: Trace, isAsked: boolean): void {
  const { force, isReadOnly } = trace.memory;
  const isChosen = force > 0 || isAsked;
  if (isChosen) {
    const notes = [
      ...(force === 0 ? [] : [`リカバリを強制する段階 ${force} で起動する`]),
      ...(isAsked ? ["読み取り専用で起動する"] : []),
      ...(force === 6 && !isAsked ? ["段階 6 の起動は、読み取り専用の起動になる"] : []),
    ];
    trace.show({
      path: visits("startup", "start"),
      note: notes.join("。"),
      rules: [
        ...(force === 0 ? [] : ["force-level", effectsOf(force)]),
        ...(force === 6 ? [{ rule: "force-level-limits", part: "rows.6" }] : []),
        ...(isReadOnly ? ["read-only-startup"] : []),
      ],
    });
  }
  trace.show({
    path: visits("startup", ...(isChosen ? [] : ["start"]), "discover", "open-system"),
    note: `${
      isReadOnly
        ? "読み取り専用の起動なので、ダブルライトファイルは読まない"
        : "ダブルライトファイルのコピーも、メモリに読む"
    }。バッファプールは空から始まる`,
    rules: [isReadOnly ? "read-only-no-purge" : "load-copies"],
    focus: { parts: ["flush-lsn", "copies", "work"] },
  });
}

function judge(trace: Trace): boolean {
  if (trace.memory.force === 6) {
    trace.show({
      path: visits("startup", "judge", "is-needed:no"),
      text: "クラッシュリカバリが要るかを判定しない",
      note: "リカバリを強制する段階が 6 なので、判定しない。コピーでのページの修復も、redo ログの適用も行わない",
      rules: [effectsOf(6)],
      focus: { parts: ["checkpoint", "flush-lsn", "redo"] },
    });
    return false;
  }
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

/** Stops the startup, which leaves the disk as it was. */
function giveUp(trace: Trace): Trace {
  trace.server = { disk: trace.disk };
  trace.show({
    text: "起動を止める",
    note: "読み取り専用の起動は、クラッシュリカバリが要るときに起動を止める。ディスクは、起動の前のまま残る",
    rules: ["read-only-stops-on-recovery"],
    focus: { parts: ["checkpoint", "flush-lsn", "redo"] },
  });
  return trace;
}

function flushApplied(trace: Trace): void {
  const { force, isReadOnly } = trace.memory;
  const dirty = dirtyPages(trace.memory);
  const path = visits("startup", "flush-save");
  if (force > 0 || isReadOnly) {
    const left =
      dirty.length === 0 ? "ダーティーページも無い" : `適用したページ ${dirty.length} 枚は、ダーティーページのまま残る`;
    trace.show({
      path,
      text: "ダーティーページを書き出さない",
      note: `${reasonOf(trace.memory, 1)}、書き出さない。${left}`,
      rules: ["flush-after-apply"],
      focus: { pages: dirty },
    });
    return;
  }
  if (dirty.length === 0)
    trace.show({ path, text: "ダーティーページを書き出す", note: "書き出すダーティーページは無い" });
  else writePages(trace, dirty, path);
}

function restore(trace: Trace): void {
  const undoPages = TRANSACTIONS.map(undoPageOf);
  if (trace.memory.force >= 5) {
    trace.setMemory({ transactions: TRANSACTIONS.map((id) => ({ id, state: "idle" })) });
    trace.show({
      path: visits("startup", "restore"),
      text: "undo ログからトランザクションを復元しない",
      note: `リカバリを強制する段階が ${trace.memory.force} なので、undo ログを見ない。コミットが済んでいないトランザクションの変更も、コミット済みとして扱う`,
      rules: [effectsOf(5)],
      focus: { files: undoPages },
    });
    return;
  }
  const pages: Memory["pages"] = { ...trace.memory.pages };
  for (const id of [...undoPages, "header"] satisfies PageId[]) pages[id] = seenPage(trace.server, id);
  const transactions = TRANSACTIONS.map((id): Transaction => ({ id, state: RESTORED[undoOf(trace.server, id).state] }));
  trace.setMemory({ pages, transactions });
  const restored = inState(trace.memory, "restored");
  trace.show({
    path: visits("startup", "restore"),
    note:
      restored.length === 0
        ? "状態が「進行中」の undo ログは無いので、作り直すトランザクションは無い"
        : `undo ログの状態が「進行中」の${namesOf(restored)} を、進行中として作り直す。変えた行は、ほかのトランザクションから守られる`,
    rules: ["restore-from-undo", "restored-state", ...(restored.length === 0 ? [] : ["implicit-lock"])],
    focus: { pages: undoPages, transactions: restored },
  });
  const history = historyOf(trace.server).length;
  trace.show({
    text: "パージの仕組みを初期化する",
    note: `${history === 0 ? "History List は空" : `History List に残っている ${history} 個の undo ログで初期化する`}。パージのスレッドは、まだ始めない`,
    rules: ["init-purge"],
    focus: { pages: ["header"] },
  });
}

function recoverDictionary(trace: Trace): void {
  const { force, isReadOnly } = trace.memory;
  const isReplayed = force === 0 && !isReadOnly;
  trace.show({
    path: visits(
      "startup",
      "return",
      "instruct-dictionary-recovery",
      "rollback-dictionary",
      "instruct-post-recovery",
      "replay-ddl",
    ),
    text: isReplayed
      ? "ディクショナリのリカバリと、DDL ログの再生"
      : "ディクショナリのリカバリをして、DDL ログを再生しない",
    note: isReplayed
      ? "このシミュレーションでは、どちらにも該当するものが無い"
      : `${reasonOf(trace.memory, 1)}、DDL ログを再生しない。このシミュレーションでは、ディクショナリのリカバリに該当するものも無い`,
    rules: ["replay-ddl-first", ...(isReplayed ? [] : [force > 0 ? LIMITS_FROM_1 : "read-only-no-purge"])],
  });
}

function startBackground(trace: Trace): void {
  const { force } = trace.memory;
  const restored = inState(trace.memory, "restored");
  const history = historyOf(trace.server).length;
  const focus = { pages: ["header"] satisfies PageId[], transactions: restored };
  if (!runsBackground(trace.memory)) {
    const left = restored.length === 0 ? "" : `。${namesOf(restored)} は、進行中のまま残る`;
    trace.show({
      path: visits("startup", "start-background"),
      text: "バックグラウンドでのロールバックとパージを始めない",
      note: `${reasonOf(trace.memory, 2)}、どちらのスレッドも始めない${left}`,
      rules: ["rollback-rest-background", "purge-start", force >= 2 ? effectsOf(2) : "read-only-no-purge"],
      focus,
    });
    return;
  }
  trace.show({
    path: visits("startup", "start-background"),
    note: `${
      restored.length === 0
        ? "戻すトランザクションは無い"
        : `${namesOf(restored)} は、接続を受け付けた後もバックグラウンドで戻す`
    }。${history === 0 ? "History List は空" : `パージは、History List に残っている ${history} 個の undo ログから続く`}`,
    rules: ["rollback-rest-background", "purge-start"],
    focus,
  });
}

/** Carries out a startup up to the start of the background threads, from nothing but what is on the disk.
 * A read-only startup that needs a crash recovery stops, and leaves the server without a memory. */
export function startUp(disk: Disk, force: ForceLevel, isAsked: boolean): Trace {
  const isReadOnly = isAsked || force === 6;
  const copies = isReadOnly ? [] : disk.copies;
  const trace = new Trace({ disk, memory: { force, isReadOnly, log: [], pages: {}, transactions: [], copies } });
  begin(trace, isAsked);
  const isNeeded = judge(trace);
  if (isNeeded && isReadOnly) return giveUp(trace);
  if (isNeeded) {
    trace.show({
      path: visits("startup", "repair-apply"),
      note: "ディスクのページと redo ログだけを使って、止まる直前のページを作り直す",
      rules: ["prepare-on-needed"],
    });
    repair(trace);
    applyRedo(trace);
  }
  flushApplied(trace);
  trace.setMemory({ copies: undefined, hash: undefined });
  restore(trace);
  recoverDictionary(trace);
  startBackground(trace);
  return trace;
}
