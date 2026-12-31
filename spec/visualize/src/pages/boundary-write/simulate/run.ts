import { ruleRef } from "../../boundary-operate/simulate/read-rules";
import { visits } from "../../operate/simulate/trace";
import { type Conditions, isInsert, newServer } from "../server";
import { change } from "./change";
import { insert } from "./insert";
import { type Frame, Trace } from "./trace";

const path = (...steps: string[]) => visits("statement", ...steps);
const rulesOf = (...texts: string[]) => texts.map(ruleRef);

function begin(trace: Trace): void {
  trace.set({ isInBegin: true });
  trace.show({
    path: [],
    text: "BEGIN: ストレージエンジンには、何も要求しない",
    note: "内部セッションは、自分が持つトランザクションの状態を進行中にする。ストレージエンジンのトランザクションは、まだ始まらない。",
    rules: rulesOf("begin-does-not-start", "transaction-per-session"),
    focus: ["session", "transaction"],
  });
}

function openTable(trace: Trace): void {
  trace.show({
    path: path("is-unused:no"),
    note: "テーブルキャッシュに、t の開いたテーブルは無い。",
    rules: rulesOf("open-when-no-unused"),
    focus: ["tableCache"],
  });
  trace.set({ opened: {}, isInUse: true });
  trace.show({
    path: path("open", "return-open-table"),
    text: "定義を渡して、テーブルを開くよう要求する",
    note: "ストレージエンジンは、渡された定義から内部形式を組み立て、開いたテーブルを返す。このステートメントは、終わりまで、この開いたテーブルを自分だけで使う。",
    rules: rulesOf("pass-definition", "build-format", "exclusive-open-table"),
    request: {
      by: "prepare",
      name: "テーブルを開く",
      takes: "データディクショナリの t の定義",
      gives: { text: "開いたテーブル" },
    },
    focus: ["opened", "format"],
  });
}

function notifyStart(trace: Trace, conditions: Conditions): void {
  trace.startStatement();
  const isLocking = !isInsert(conditions);
  trace.show({
    path: path("notify-start"),
    note: [
      "ストレージエンジンは、ここから終わりの知らせまでの操作を、1 つのトランザクションに結びつける。トランザクションは、まだ始めない。",
      "ステートメントが最初にテーブルを使うときなので、サーバーは、分離レベル (REPEATABLE READ) も伝える。",
      isLocking ? "開いたテーブルで取る行ロックのモード (排他) も伝える。" : "",
    ].join(""),
    rules: rulesOf("bind-to-transaction", "tell-isolation-level", ...(isLocking ? ["tell-lock-mode"] : [])),
    request: { by: "session", name: "ステートメントの始まりを知らせる" },
    focus: ["transaction"],
  });
}

const lockText = (trace: Trace, text: string): string => (trace.server.transaction.locks.length > 0 ? text : "");

function endStatement(trace: Trace): void {
  trace.show({
    path: path("notify-end"),
    note: "この知らせまでの操作が、1 つのトランザクションに結びつく。",
    rules: rulesOf("bind-to-transaction"),
    request: { by: "session", name: "ステートメントの終わりを知らせる" },
    focus: ["transaction"],
  });
  if (trace.server.isInBegin) {
    trace.show({
      path: path("is-outside:no"),
      note: `BEGIN で始めたトランザクションの中なので、ストレージエンジンは、終わりの知らせではコミットしない。トランザクションは、進行中のまま続く。${lockText(trace, "行ロックも持ったまま。")}`,
      rules: rulesOf("autocommit", "transaction-per-session"),
      isInside: true,
      focus: ["transaction", "session"],
    });
    return;
  }
  const released = lockText(trace, "取っていた行ロックを解放する。");
  trace.setTransaction({ state: "コミット済み", locks: [] });
  trace.show({
    path: path("is-outside:yes", "commit"),
    note: `BEGIN で始めたトランザクションの外なので、ストレージエンジンは、終わりの知らせを受けて、このステートメントをコミットする。${released}`,
    rules: rulesOf("autocommit"),
    isInside: true,
    focus: ["transaction"],
  });
}

/** The error of a row ends the statement: the session instructs a rollback and not the end. */
function rollBackStatement(trace: Trace): void {
  const { isInBegin, counter } = trace.server;
  const taken = trace.takeBack("statement");
  const undone =
    taken.length > 0 ? `このステートメントが挿入した id = ${taken.join("、")} の行が無くなる` : "戻す行は無い";
  const kept = lockText(trace, "ステートメントのロールバックは行ロックを解放しないので、行ロックも持ったまま。");
  const released = lockText(trace, "取っていた行ロックを解放する。");
  if (!isInBegin) trace.setTransaction({ state: "未開始", locks: [] });
  const operation = "ステートメントのロールバックを指示する";
  trace.show({
    path: [],
    text: operation,
    note: [
      "エラーが返ったので、内部セッションは、ステートメントの終わりを知らせる代わりにステートメントのロールバックを指示する。",
      `ストレージエンジンは、テーブルをステートメントの開始時点に戻す。${undone}。カウンタは戻さないので、${counter} のまま。`,
      isInBegin
        ? `BEGIN で始めたトランザクションは、進行中のまま続く。${kept}`
        : `BEGIN の外では、この指示がトランザクション全体のロールバックになる。${released}`,
    ].join(""),
    rules: rulesOf("scope-of-instruction", "counter-not-rolled-back"),
    request: { by: "session", name: operation },
    written: taken,
    focus: ["transaction", "counter"],
  });
}

function returnTable(trace: Trace): void {
  const operation = "リセットする (テーブルキャッシュに返す前)";
  const kept = trace.opened.reservedWith === undefined ? "" : "AUTO_INCREMENT の開始値と増分は、捨てない。";
  trace.set({ rowBuffer: undefined });
  trace.show({
    path: path("reset"),
    note: `ストレージエンジンが捨てるインデックス条件とレコードバッファは、渡されていない。${kept}`,
    rules: rulesOf(`operations/rows.${operation}`, "reset-before-return"),
    request: { by: "session", name: operation, takes: "なし", gives: { text: "なし" } },
    focus: ["opened", ...(kept === "" ? [] : ["reservedWith" as const])],
  });
  trace.set({ isInUse: false });
  trace.show({
    path: path("return-to-cache"),
    note: "次に t を開くセッションは、この開いたテーブルを、開く操作を要求せずに使える。",
    rules: rulesOf("keep-in-table-cache"),
    focus: ["tableCache"],
  });
}

function endTransaction(trace: Trace, { ending }: Conditions): void {
  const { counter, transaction } = trace.server;
  const released = lockText(trace, "取っていた行ロックを解放する。");
  const isStarted = transaction.state === "進行中";
  trace.set({ isInBegin: false });
  if (ending === "commit") {
    const operation = "コミットを指示する";
    if (isStarted) trace.setTransaction({ state: "コミット済み", locks: [] });
    trace.show({
      path: [],
      text: `COMMIT: ${operation}`,
      note: `内部セッションが、トランザクション全体のコミットを指示する。サーバーのコミットは、ストレージエンジンのコミットそのもの。${isStarted ? `ストレージエンジンは、トランザクションをコミットする。${released}` : "ストレージエンジンのトランザクションは、始まっていない。"}`,
      rules: rulesOf("scope-of-instruction", "commit-is-engine-commit"),
      request: { by: "session", name: operation },
      focus: ["session", "transaction"],
    });
    return;
  }
  const operation = "ロールバックを指示する";
  const taken = trace.takeBack("transaction");
  const isGone = taken.some((id) => !trace.server.records.some((record) => record.id === id));
  const back = isGone ? "の行が無くなる" : "の行が、トランザクションの前の値に戻る";
  const undone = taken.length > 0 ? `id = ${taken.join("、")} ${back}` : "戻す行は無い";
  trace.setTransaction({ state: "未開始", locks: [] });
  trace.show({
    path: [],
    text: `ROLLBACK: ${operation}`,
    note: `内部セッションが、トランザクション全体のロールバックを指示する。ストレージエンジンは、テーブルをトランザクションの開始時点に戻す。${undone}。${released}カウンタは戻さないので、${counter} のまま。`,
    rules: rulesOf("scope-of-instruction", "counter-not-rolled-back"),
    request: { by: "session", name: operation },
    written: taken,
    focus: ["session", "transaction", "counter"],
  });
}

/** Every step of the statement, with the BEGIN before it and the end of the transaction after it where it has them. */
export function run(conditions: Conditions): Frame[] {
  const trace = new Trace(newServer());
  if (conditions.isInBegin) begin(trace);
  openTable(trace);
  notifyStart(trace, conditions);
  const isDone = isInsert(conditions) ? insert(trace, conditions) : (change(trace, conditions), true);
  if (isDone) endStatement(trace);
  else rollBackStatement(trace);
  returnTable(trace);
  if (conditions.isInBegin) endTransaction(trace, conditions);
  return trace.frames;
}
