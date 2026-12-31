import { visits } from "../../operate/simulate/trace";
import { byEntry, entryText, isAnyOpen, type Next, type RowLogRecord, type Server } from "../server";
import type { Trace } from "./trace";
import { withEntry, withoutEntry } from "./write";

type Going = Exclude<Next, "committed" | "rolled back">;

/** Whether the DDL can go on. The preparation and the commit wait for every other transaction to end. */
export function canAdvance(server: Server): boolean {
  if (server.next === "committed" || server.next === "rolled back") return false;
  return !((server.next === "prepare" || server.next === "commit") && isAnyOpen(server));
}

function prepare(trace: Trace): string {
  trace.show({
    path: visits("inplace", "instruct-prepare"),
    note: "ほかのトランザクションが終わるのを待ち、排他のメタデータロックの下で行う",
    rules: [{ rule: "inplace-phases" }],
  });
  trace.set({
    ddlLog: [{ id: 1, kind: "B+Tree の解放", target: "c のインデックス", state: "deleted" }],
    index: { state: "作成中", entries: [], isCorrupted: false, isDirty: false },
  });
  trace.show({
    path: visits("inplace", "is-rebuild:no", "create-btree"),
    note: "別のトランザクションが B+Tree の解放を DDL ログに記録し、DDL のトランザクションがその記録を消す",
    rules: [{ rule: "prepare-ddl-log" }, { rule: "write-by-operation", part: "rows.2" }],
    focus: { parts: ["ddl log"] },
  });
  trace.set({ rowLog: { blocks: [], applied: 0, memory: [] }, view: trace.server.rows, next: "scan" });
  trace.show({
    path: visits("inplace", "allocate-row-log"),
    note: "ここから先の DML は、行ログに書く。走査に使う Read View も、ここで作る",
    rules: [{ rule: "allocate-row-log" }, { rule: "one-row-log" }, { rule: "index-states", part: "rows.2" }],
    focus: { parts: ["memory"] },
  });
  return "準備の段が終わった";
}

function scan(trace: Trace): string {
  trace.show({ path: visits("inplace", "instruct-main"), rules: [{ rule: "inplace-phases" }] });
  const rows = (trace.server.view ?? []).filter(({ isDeleted }) => !isDeleted);
  const entries = rows.map(({ value, key }) => ({ value, key }));
  trace.set({ buildFile: { entries, isSorted: false }, next: "sort" });
  trace.show({
    path: [...visits("inplace", "build"), ...visits("build-index", "is-order-kept:no", "scan")],
    note: "準備の段の Read View で読むので、その後の変更は入らない。変更は、行ログの適用で入る",
    focus: { keys: rows.map(({ key }) => key), parts: ["build file"] },
  });
  return `${entries.length} 件のエントリーを集めた`;
}

function sort(trace: Trace): string {
  const { entries = [] } = trace.server.buildFile ?? {};
  trace.set({ buildFile: { entries: entries.toSorted(byEntry), isSorted: true }, next: "load" });
  trace.show({
    path: visits("build-index", "sort"),
    note: "c の値の順に並べる。値が同じなら、id の順にする",
    focus: { parts: ["build file"] },
  });
  return "エントリーが、インデックスの順に並んだ";
}

function load(trace: Trace): string {
  const { entries = [] } = trace.server.buildFile ?? {};
  trace.setIndex({ entries, isDirty: true });
  trace.set({ buildFile: undefined, next: "flush" });
  trace.show({
    path: visits("build-index", "bulk-load"),
    note: "ページは、まだメモリにだけある",
    rules: [{ rule: "bulk-load-no-redo" }],
    focus: { entries },
  });
  return `B+Tree に ${entries.length} 件のエントリーが入った`;
}

function flush(trace: Trace): string {
  trace.setIndex({ isDirty: false });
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

/** Gives up on the index when the row log has reached its limit. */
function fail(trace: Trace): string {
  trace.setIndex({ state: "中止" });
  trace.set({ rowLog: undefined, next: "roll back" });
  trace.show({
    path: visits("inplace", "apply-row-log"),
    text: "行ログを適用できず、DDL が失敗する",
    note: "行ログが上限に達していて、足りない記録がある。インデックスの作成を中止し、行ログを解放する",
    rules: [{ rule: "row-log-limit" }, { rule: "index-states", part: "rows.3" }],
  });
  return "DDL が失敗した。DDL のトランザクションは、まだ戻していない";
}

function applyRecord(trace: Trace, { kind, value, key }: RowLogRecord, from: "file" | "memory"): void {
  const entry = { value, key };
  const { entries } = trace.index;
  trace.setIndex({ entries: kind === "挿入" ? withEntry(entries, entry) : withoutEntry(entries, entry) });
  trace.show({
    path: visits("inplace", "apply-row-log"),
    note: `${kind}の記録: エントリー ${entryText(entry)} を B+Tree ${kind === "挿入" ? "に入れる" : "から消す"}`,
    rules: [{ rule: "apply-row-log", part: "rows.1" }],
    focus: { entries: [entry], parts: [from] },
  });
}

/** Applies one block of the row log. That of the memory is the last, after which the DML writes to the B+Tree. */
function apply(trace: Trace): string {
  if (trace.index.isCorrupted) return fail(trace);
  const { blocks, applied, memory } = trace.rowLog;
  if (applied < blocks.length) {
    for (const record of blocks[applied]) applyRecord(trace, record, "file");
    trace.set({ rowLog: { ...trace.rowLog, applied: applied + 1 } });
    const last = trace.frames.at(-1);
    if (last !== undefined) last.server = trace.server;
    return "一時ファイルのブロックを 1 つ適用した";
  }
  for (const record of memory) applyRecord(trace, record, "memory");
  trace.setIndex({ state: "完了" });
  trace.set({ rowLog: undefined, next: "commit" });
  trace.show({
    text: "行ログの適用を終え、インデックスの作成の状態を完了にする",
    note: "行ログを解放する。ここから先の DML は、作ったインデックスの B+Tree に書く",
    rules: [{ rule: "index-states", part: "rows.1" }],
  });
  return "本体の段が終わった";
}

function commit(trace: Trace): string {
  trace.show({
    path: visits("inplace", "instruct-commit"),
    note: "ほかのトランザクションが終わるのを待ってから指示する",
    rules: [{ rule: "inplace-phases" }],
  });
  trace.show({
    path: visits("inplace", "apply-rest"),
    note: "インデックスの作成では、本体の段で適用し終えているので、残りは無い",
    rules: [{ rule: "apply-row-log", part: "rows.1" }],
  });
  trace.show({
    path: visits("inplace", "write-ddl-log", "is-rebuilt:no"),
    text: "コミットしたら行う操作は無い",
    note: "消すインデックスが無く、テーブルも作り直していないので、DDL ログに記録しない",
  });
  trace.set({ ddlLog: [], view: undefined, next: "committed" });
  trace.show({
    text: "DDL のトランザクションをコミットする",
    note: "B+Tree の解放の記録は、消えたまま確定する",
    rules: [{ rule: "transaction-sync" }, { rule: "write-by-operation", part: "rows.2" }],
    focus: { parts: ["ddl log"] },
  });
  return "インデックスを作り終えた";
}

function rollBack(trace: Trace): string {
  trace.set({ ddlLog: trace.server.ddlLog.map((record) => ({ ...record, state: "left" })) });
  trace.show({
    text: "DDL のトランザクションをロールバックする",
    note: "B+Tree の解放の記録を消した変更が戻り、記録が残る",
    rules: [{ rule: "write-by-operation", part: "rows.2" }],
    focus: { parts: ["ddl log"] },
  });
  trace.setIndex({ state: "中止して削除済み", entries: [] });
  trace.set({ ddlLog: [], view: undefined, next: "rolled back" });
  trace.show({
    text: "DDL ログを再生して、作った B+Tree を解放する",
    note: "再生した記録は、別のトランザクションで消してコミットする",
    rules: [
      { rule: "replay-after-commit" },
      { rule: "record-contents", part: "rows.1" },
      { rule: "replay-free-tree" },
      { rule: "replay-one-by-one" },
      { rule: "index-states", part: "rows.4" },
    ],
  });
  return "テーブルは、c のインデックスが無い元の形のまま残る";
}

/** What the DDL does, by the name of the step. */
export const ADVANCE: Record<Going, (trace: Trace) => string> = {
  prepare,
  scan,
  sort,
  load,
  flush,
  apply,
  commit,
  "roll back": rollBack,
};

/** What the button of the DDL says for the step that comes next. */
export const NEXT_TEXTS: Record<Next, string> = {
  prepare: "準備の段を行う",
  scan: "走査してエントリーを集める",
  sort: "エントリーを並べ替える",
  load: "一括ロードする",
  flush: "ページを書き出す",
  apply: "行ログのブロックを 1 つ適用する",
  commit: "コミットの段を行う",
  "roll back": "失敗した DDL を戻す",
  committed: "DDL は終わった",
  "rolled back": "DDL は終わった",
};
