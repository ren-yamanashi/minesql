import { visits } from "../../operate/simulate/trace";
import { type Conditions, endsOf, getsBuffer, newOpened, newServer, type Server, type Table } from "../server";
import { ruleRef } from "./read-rules";
import { endText } from "./read-text";
import { scan } from "./scan";
import { type Frame, type Request, Trace } from "./trace";

const path = (...steps: string[]) => visits("statement", ...steps);
const rulesOf = (...texts: string[]) => texts.map(ruleRef);

function openTable(trace: Trace): void {
  trace.show({
    path: path("is-unused:no"),
    note: "テーブルキャッシュに、t の開いたテーブルは無い。",
    rules: rulesOf("open-when-no-unused"),
    focus: ["tableCache"],
  });
  trace.set({ opened: newOpened(), isInUse: true });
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

function takeTable(trace: Trace): void {
  const left = trace.opened.rowCache.length;
  trace.show({
    path: path("is-unused:yes"),
    note: "テーブルキャッシュに、前のステートメントが使い終えた t の開いたテーブルがある。開く操作は要求しない。",
    rules: rulesOf("keep-in-table-cache"),
    focus: ["tableCache"],
  });
  trace.set({ isInUse: true });
  trace.show({
    path: path("take"),
    note: "プリペアが、テーブルキャッシュから取る。ストレージエンジンには何も要求しない。このステートメントは、終わりまで、この開いたテーブルを自分だけで使う。",
    rules: rulesOf("keep-in-table-cache", "exclusive-open-table"),
    focus: ["tableCache"],
  });
  const operation = "状態をリセットする (テーブルキャッシュから取った後)";
  trace.show({
    path: path("reset-state"),
    note: `ストレージエンジンは、開いたテーブルを、取ったセッションのトランザクションに結びつけ直す。${left > 0 ? `前のステートメントが残した ${left} 行は、まだ 8 行分のキャッシュにある。` : ""}`,
    rules: rulesOf(`operations/rows.${operation}`, "reset-after-take"),
    request: { by: "prepare", name: operation, takes: "なし", gives: { text: "なし" } },
    focus: ["opened", "transaction"],
  });
}

function show(trace: Trace, request: Omit<Request, "by">, note: string, rules: string[], focus: Frame["focus"]) {
  trace.show({
    path: path("access"),
    text: `${request.name}${request.name === "レコードバッファを使えるかを問う" ? `: ${request.gives?.text}` : ""}`,
    note,
    rules: rulesOf(`operations/rows.${request.name}`, ...rules),
    request: { by: "executor", ...request },
    focus,
  });
}

function askForBuffer(trace: Trace, conditions: Conditions, { bufferRows }: Table): void {
  const isUsable = getsBuffer(conditions);
  show(
    trace,
    {
      name: "レコードバッファを使えるかを問う",
      takes: "なし",
      gives: { text: isUsable ? "使える" : "使えない" },
    },
    isUsable
      ? "ロックを取らない読み取りなので、ストレージエンジンは先読みする。使えると答える。"
      : "ロック読み取りでは、ストレージエンジンは先読みしない。使えないと答え、サーバーはレコードバッファを渡さない。",
    [`give-record-buffer/rows.${isUsable ? 1 : 2}`, "prefetch-reads"],
    [],
  );
  if (!isUsable) return;
  trace.setOpened({ buffer: [] });
  show(
    trace,
    { name: "レコードバッファを渡す", takes: `${bufferRows} 行分のレコードバッファ`, gives: { text: "なし" } },
    `エグゼキュータが、${bufferRows} 行分のレコードバッファを作って渡す。溜められる行数を決めるのは、サーバー。`,
    ["give-record-buffer/rows.1", "record-buffer-size"],
    ["buffer"],
  );
}

function prepareScan(trace: Trace, conditions: Conditions, table: Table): void {
  if (conditions.hasCondition) {
    trace.setOpened({ hasCondition: true });
    show(
      trace,
      { name: "インデックス条件を渡す", takes: "インデックス (a, b) と、b % 2 = 0", gives: { text: "なし" } },
      "WHERE のうち、インデックスのカラムだけで判定できる b % 2 = 0 を渡す。ストレージエンジンは、範囲の中のレコードを読むたびに、この条件を判定する。",
      [],
      ["condition"],
    );
  }
  show(
    trace,
    { name: "使うインデックスを決める", takes: "インデックス (a, b)", gives: { text: "なし" } },
    "この後の、キーで探す操作と、前後へ進む操作は、インデックス (a, b) を読む。",
    [],
    ["opened"],
  );
  if (conditions.wantsBuffer) askForBuffer(trace, conditions, table);
  const { isBackward, hasCondition } = conditions;
  if (isBackward && !hasCondition) return;
  const { low, high } = endsOf(conditions);
  trace.setOpened({ rangeEnd: isBackward ? low : high });
  const direction = isBackward ? "逆順" : "昇順";
  show(
    trace,
    { name: "範囲の終わりを渡す", takes: `${endText(conditions)}、キーを含む、${direction}`, gives: { text: "なし" } },
    `エグゼキュータは、位置を決める操作を要求する前に、範囲の終わりを開いたテーブルに渡す。${isBackward ? "逆順の走査では、インデックス条件を渡したときだけ渡す。" : "昇順の走査では、どの範囲でも渡す。"}`,
    [`give-range-end/cases.${isBackward ? 2 : 1}`],
    ["rangeEnd"],
  );
}

function endScan(trace: Trace): void {
  const { buffer, rangeEnd } = trace.opened;
  const left = buffer?.length ?? 0;
  trace.setOpened({ buffer: undefined, rangeEnd: undefined });
  const detached = [
    ...(buffer === undefined ? [] : ["レコードバッファは、開いたテーブルから外れる。"]),
    ...(left > 0 ? [`レコードバッファに残った ${left} 行は、返されないまま無くなる。`] : []),
    ...(rangeEnd === undefined ? [] : ["範囲の終わりは、開いたテーブルから外れる。"]),
  ];
  show(
    trace,
    { name: "インデックスの走査を終える", takes: "なし", gives: { text: "なし" } },
    `エグゼキュータは、行を読み終えると、インデックスの走査を終える操作を要求する。${detached.join("")}`,
    [
      ...(buffer === undefined ? [] : ["detach-record-buffer"]),
      ...(rangeEnd === undefined ? [] : ["detach-range-end"]),
    ],
    ["rangeEnd", "buffer"],
  );
}

function endStatement(trace: Trace, conditions: Conditions): void {
  trace.show({
    path: path("notify-end"),
    note: "この知らせまでの操作が、1 つのトランザクションに結びつく。",
    rules: rulesOf("bind-to-transaction"),
    request: { by: "session", name: "ステートメントの終わりを知らせる" },
    focus: ["transaction"],
  });
  trace.setTransaction({ state: "コミット済み", hasReadView: false, locks: [] });
  trace.show({
    path: path("is-outside:yes", "commit"),
    note: `BEGIN で始めたトランザクションの外なので、ストレージエンジンは、終わりの知らせを受けて、このステートメントをコミットする。${conditions.isLocking ? "取っていた行ロックを解放する。" : "Read View を閉じる。"}`,
    rules: rulesOf("autocommit"),
    focus: ["transaction"],
  });
  const operation = "リセットする (テーブルキャッシュに返す前)";
  const left = trace.opened.rowCache.length;
  trace.setOpened({ hasCondition: false });
  trace.show({
    path: path("reset"),
    note: `${conditions.hasCondition ? "ストレージエンジンは、渡されたインデックス条件を捨てる。" : "ストレージエンジンが捨てるインデックス条件とレコードバッファは、残っていない。"}${left > 0 ? `8 行分のキャッシュに残った ${left} 行は、次に位置を決める操作が捨てる。` : ""}`,
    rules: rulesOf(`operations/rows.${operation}`, "reset-before-return"),
    request: { by: "session", name: operation, takes: "なし", gives: { text: "なし" } },
    focus: ["condition", "buffer"],
  });
  trace.set({ isInUse: false });
  trace.show({
    path: path("return-to-cache"),
    note: "次に t を開くセッションは、この開いたテーブルを、開く操作を要求せずに使える。",
    rules: rulesOf("keep-in-table-cache"),
    focus: ["tableCache"],
  });
}

const PLAIN: Conditions = {
  isPoint: false,
  isBackward: false,
  hasCondition: false,
  wantsBuffer: false,
  isLocking: false,
  hasUnused: false,
};

/** The server before the statement. An unused opened table has what a scan of the range left in it. */
export function startServer({ hasUnused }: Conditions, table: Table): Server {
  if (!hasUnused) return newServer();
  const left = run(PLAIN, table).at(-1)?.server.opened;
  return newServer({ ...newOpened(), rowCache: left?.rowCache ?? [] });
}

/** Every step of the statement, from the opened table to its return to the table cache. */
export function run(conditions: Conditions, table: Table): Frame[] {
  const trace = new Trace(startServer(conditions, table));
  if (conditions.hasUnused) takeTable(trace);
  else openTable(trace);
  trace.show({
    path: path("notify-start"),
    note: "ストレージエンジンは、ここから終わりの知らせまでの操作を、1 つのトランザクションに結びつける。トランザクションは、まだ始めない。",
    rules: rulesOf("bind-to-transaction"),
    request: { by: "session", name: "ステートメントの始まりを知らせる" },
    focus: ["transaction"],
  });
  prepareScan(trace, conditions, table);
  scan(trace, conditions, table);
  endScan(trace);
  endStatement(trace, conditions);
  return trace.frames;
}
