import { type Visit, visits } from "../../operate/simulate/trace";
import { byEntry, type Entry, entryText, isOfIndex, isUnique, type LoggedRow } from "../server";
import type { FrameInput, Trace } from "./trace";

export const FAILED = "DDL が失敗した。DDL のトランザクションは、まだ戻していない";

/** Fails the rebuild, whose row log has reached its limit. The row log stays until the rollback. */
export function failRebuild(trace: Trace, path: Visit[], when: string): string {
  trace.set({ buildFile: undefined, failedAt: trace.server.next, next: "roll back" });
  trace.show({
    path,
    text: `${when}に行ログのエラーを見つけ、DDL が失敗する`,
    note: "行ログが上限に達していて、足りない記録がある。元のテーブルは変わらない",
    rules: [{ rule: "row-log-limit" }, { rule: "row-log-limit-error", part: "rows.2" }],
    focus: { parts: ["file"] },
  });
  return FAILED;
}

/** Fails the DDL, whose collected entries have a value twice. An index creation frees its row log at once. */
function failTwice(trace: Trace, path: Visit[], one: Entry, other: Entry): string {
  const isOfTable = trace.server.newTable !== undefined;
  if (!isOfTable) {
    trace.setIndex({ state: "中止", isCorrupted: true });
    trace.set({ rowLog: undefined });
  }
  trace.set({ failedAt: "sort", next: "roll back" });
  trace.show({
    path,
    text: "集めたエントリーの中で一意のキーが重なり、DDL が失敗する",
    note: `エントリー ${entryText(one)} と ${entryText(other)} の c の値が同じ。${isOfTable ? "元のテーブルは変わらない" : "インデックスに破損の印を付けて作成を中止し、行ログを解放する"}`,
    rules: [
      { rule: "build-duplicate-key" },
      ...(isOfTable ? [] : [{ rule: "fail-build-of-index" }, { rule: "index-states", part: "rows.3" }]),
    ],
    focus: { entries: [one, other], parts: ["build file"] },
  });
  return FAILED;
}

/** The rows that the scan reads: those of the Read View of the preparation. */
const scannedOf = (trace: Trace): LoggedRow[] =>
  (trace.server.view ?? []).filter(({ isDeleted }) => !isDeleted).map(({ key, value, by }) => ({ key, value, by }));

const VIEW_NOTE = "準備の段の Read View で読むので、その後の変更は入らない。変更は、行ログの適用で入る";

/**
 * Keeps on the index the largest ID of the transactions that have written an insertion to the row log, and says so. The
 * new table of a rebuild has the ID of the DDL alone.
 */
function keepRowLogId(trace: Trace): Pick<FrameInput, "note" | "rules"> {
  const { index, rowLog } = trace.server;
  if (index === undefined || rowLog === undefined) return {};
  const records = [...rowLog.blocks.flat(), ...rowLog.memory].filter(isOfIndex);
  const ids = records.flatMap(({ by }) => by ?? []);
  if (ids.length === 0) return {};
  const rowLogId = Math.max(...ids);
  trace.setIndex({ rowLogId });
  return {
    note: `挿入を行ログに書いたトランザクションの最大の ID ${rowLogId} を、インデックスに控える。読み取りにインデックスを使うには、作ったトランザクションの ID ${index.trxId} に加えて、この ID も Read View から見える必要がある`,
    rules: [{ rule: "usable-index" }],
  };
}

export function scan(trace: Trace): string {
  const isOfTable = trace.server.newTable !== undefined;
  trace.show({ path: visits("inplace", "instruct-main"), rules: [{ rule: "inplace-phases" }] });
  const path = [...visits("inplace", "build"), ...visits("build-index", "is-order-kept:no", "scan")];
  if (trace.rowLog.hasError) return failRebuild(trace, path, "走査の途中");
  const entries = scannedOf(trace);
  trace.set({ buildFile: { entries, isSorted: false }, next: "sort" });
  const { note, rules } = keepRowLogId(trace);
  const first = isOfTable ? `クラスタ化インデックスのエントリーなので、行の全体を集める。${VIEW_NOTE}` : VIEW_NOTE;
  trace.show({
    path,
    note: note === undefined ? first : `${first}。${note}`,
    rules,
    focus: { keys: entries.map(({ key }) => key), parts: ["build file"] },
  });
  return `${entries.length} 件のエントリーを集めた`;
}

export function sort(trace: Trace): string {
  const path = visits("build-index", "sort");
  // An index creation finds the limit only when it applies the row log
  if (trace.server.newTable !== undefined && trace.rowLog.hasError)
    return failRebuild(trace, path, "並びのマージの途中");
  const { entries = [] } = trace.server.buildFile ?? {};
  const sorted = entries.toSorted(byEntry);
  trace.set({ buildFile: { entries: sorted, isSorted: true }, next: "load" });
  const twice = isUnique(trace.server.statement)
    ? sorted.findIndex(({ value }, at) => value === sorted[at + 1]?.value)
    : -1;
  if (twice >= 0) return failTwice(trace, path, sorted[twice], sorted[twice + 1]);
  trace.show({
    path,
    note: "c の値の順に並べる。値が同じなら、id の順にする",
    focus: { parts: ["build file"] },
  });
  return "エントリーが、インデックスの順に並んだ";
}

/** Loads the index on c: that of an index creation, or that of the new table. */
export function load(trace: Trace): string {
  const path = visits("build-index", "bulk-load");
  const isOfTable = trace.server.newTable !== undefined;
  if (isOfTable && trace.rowLog.hasError) return failRebuild(trace, path, "一括ロードの途中");
  const entries = (trace.server.buildFile?.entries ?? []).map(({ value, key }) => ({ value, key }));
  if (isOfTable) trace.setNewTable({ entries });
  else trace.setIndex({ entries, isDirty: true });
  trace.set({ buildFile: undefined, next: "flush" });
  trace.show({
    path,
    note: isOfTable
      ? "新しいテーブルの c のインデックスに入れる。ページは、まだメモリにだけある"
      : "ページは、まだメモリにだけある",
    rules: [{ rule: "bulk-load-no-redo" }],
    focus: isOfTable ? { parts: ["index"] } : { entries },
  });
  return `B+Tree に ${entries.length} 件のエントリーが入った`;
}

/** Loads the new table from the sorted rows, or from the scan itself when the DDL keeps the primary key. */
export function loadTable(trace: Trace): string {
  const isInScanOrder = trace.server.statement !== "change primary key";
  if (isInScanOrder) trace.show({ path: visits("inplace", "instruct-main"), rules: [{ rule: "inplace-phases" }] });
  const path = isInScanOrder
    ? [...visits("inplace", "build"), ...visits("build-index", "is-order-kept:yes", "load-in-scan-order")]
    : visits("build-index", "bulk-load");
  if (trace.rowLog.hasError) return failRebuild(trace, path, isInScanOrder ? "走査の途中" : "一括ロードの途中");
  const rows = isInScanOrder ? scannedOf(trace) : (trace.server.buildFile?.entries ?? []);
  trace.setNewTable({ rows, isDirty: true });
  trace.set({ buildFile: undefined, next: "flush" });
  trace.show({
    path,
    note: isInScanOrder
      ? `主キーの順が変わらないので、一時ファイルに書かず、並べ替えもしない。${VIEW_NOTE}`
      : "行のトランザクション ID は、元のテーブルの行のものを引き継ぐ。ページは、まだメモリにだけある",
    rules: [...(isInScanOrder ? [{ rule: "keep-scan-order" }] : []), { rule: "bulk-load-no-redo" }],
    focus: { entries: rows, keys: isInScanOrder ? rows.map(({ key }) => key) : undefined },
  });
  return `新しいテーブルに ${rows.length} 件の行が入った`;
}

/** Loads the new table in the order of the scan, which collects the entries of its index on c as well. */
export function scanAndLoad(trace: Trace): string {
  const entries = scannedOf(trace);
  const result = loadTable(trace);
  if (trace.server.next === "roll back") return result;
  trace.set({ buildFile: { entries, isSorted: false }, next: "sort" });
  trace.show({
    text: "同じ走査で、c のインデックスのエントリーを集める",
    note: "c のインデックスは走査した順と並びが違うので、一時ファイルに書いて並べ替える",
    focus: { parts: ["build file"] },
  });
  return `${result}。c のインデックスのエントリーも集めた`;
}

export function flush(trace: Trace): string {
  if (trace.server.newTable === undefined) trace.setIndex({ isDirty: false });
  else trace.setNewTable({ isDirty: false });
  trace.set({ next: "apply" });
  trace.show({
    path: visits("build-index", "flush-pages"),
    note: "一括ロードはページの中身を redo ログに書いていないので、ページを書き出して残す",
    rules: [{ rule: "flush-before-apply" }],
  });
  trace.show({
    path: visits("build-index", "is-mark-skipped:no", "write-load-mark"),
    note: "他のトランザクションの書き込みを止めていないので、印を書く",
  });
  return "作ったページを書き出した";
}
