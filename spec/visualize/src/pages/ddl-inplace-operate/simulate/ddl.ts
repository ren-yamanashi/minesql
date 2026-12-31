import { visits } from "../../operate/simulate/trace";
import {
  type Entry,
  emptyRowLog,
  entryText,
  type IndexRecord,
  isAnyOpen,
  isOfIndex,
  isRebuild,
  isUnique,
  type Next,
  type Server,
  type Statement,
} from "../server";
import { FAILED, flush, load, loadTable, scan, scanAndLoad, sort } from "./build";
import { startDdl } from "./ddl-log";
import { applyTable, commitTable, prepareTable, rollBackTable } from "./rebuild";
import type { Trace } from "./trace";
import { takenBy, withEntry, withoutEntry } from "./write";

type Going = Exclude<Next, "committed" | "rolled back">;

/** Whether the DDL can go on. The preparation and the commit wait for the transactions of the DML to end. */
export function canAdvance(server: Server): boolean {
  if (server.next === "committed" || server.next === "rolled back") return false;
  return !((server.next === "prepare" || server.next === "commit") && isAnyOpen(server));
}

function prepare(trace: Trace): string {
  const trxId = startDdl(trace);
  trace.set({
    ddlLog: [{ id: 1, kind: "B+Tree の解放", target: "c のインデックス", state: "deleted" }],
    index: { state: "作成中", trxId, entries: [], isCorrupted: false, isDirty: false },
  });
  trace.show({
    path: visits("inplace", "is-rebuild:no", "create-btree"),
    note: "別のトランザクションが B+Tree の解放を DDL ログに記録し、DDL のトランザクションがその記録を消す",
    rules: [{ rule: "prepare-ddl-log" }, { rule: "write-by-operation", part: "rows.2" }],
    focus: { parts: ["ddl log"] },
  });
  trace.set({ rowLog: emptyRowLog(), view: trace.server.rows, next: "scan" });
  trace.show({
    path: visits("inplace", "allocate-row-log"),
    note: "ここから先の DML は、行ログに書く。走査に使う Read View も、ここで作る",
    rules: [{ rule: "allocate-row-log" }, { rule: "one-row-log" }, { rule: "index-states", part: "rows.2" }],
    focus: { parts: ["memory"] },
  });
  return "準備の段が終わった";
}

/** Gives up on the index when the row log has reached its limit. */
function fail(trace: Trace): string {
  trace.setIndex({ state: "中止" });
  trace.set({ rowLog: undefined, failedAt: "apply", next: "roll back" });
  trace.show({
    path: visits("inplace", "apply-row-log"),
    text: "行ログを適用できず、DDL が失敗する",
    note: "行ログが上限に達していて、足りない記録がある。インデックスの作成を中止し、行ログを解放する",
    rules: [
      { rule: "row-log-limit" },
      { rule: "row-log-limit-error", part: "rows.1" },
      { rule: "fail-apply-of-index" },
      { rule: "index-states", part: "rows.3" },
    ],
  });
  return FAILED;
}

/** Gives up on the unique index, which has an entry of another row with the value. */
function failTaken(trace: Trace, entry: Entry, taken: Entry): void {
  trace.setIndex({ state: "中止", isCorrupted: true });
  trace.set({ rowLog: undefined, failedAt: "apply", next: "roll back" });
  trace.show({
    path: visits("inplace", "apply-row-log"),
    text: "一意のキーが重なり、DDL が失敗する",
    note: `エントリー ${entryText(taken)} が既にあるので、エントリー ${entryText(entry)} を入れられない。インデックスに破損の印を付けて作成を中止し、行ログを解放する`,
    rules: [{ rule: "apply-duplicate-key" }, { rule: "fail-apply-of-index" }, { rule: "index-states", part: "rows.3" }],
    focus: { entries: [taken] },
  });
}

/** Applies the record, and says whether it could. */
function applyRecord(trace: Trace, { kind, value, key }: IndexRecord, from: "file" | "memory"): boolean {
  const entry = { value, key };
  const { entries } = trace.index;
  const isInsert = kind === "挿入";
  const taken = isInsert && isUnique(trace.server.statement) ? takenBy(entries, entry) : undefined;
  if (taken !== undefined) {
    failTaken(trace, entry, taken);
    return false;
  }
  trace.setIndex({ entries: isInsert ? withEntry(entries, entry) : withoutEntry(entries, entry) });
  trace.show({
    path: visits("inplace", "apply-row-log"),
    note: `${kind}の記録: エントリー ${entryText(entry)} を${isInsert ? " B+Tree に入れる" : "、削除マークを付けずに B+Tree から取り除く"}`,
    rules: [
      { rule: "apply-row-log", part: "rows.1" },
      { rule: "apply-by-record", part: `rows.${isInsert ? 4 : 5}` },
    ],
    focus: { entries: [entry], parts: [from] },
  });
  return true;
}

/** Applies one block of the row log. That of the memory is the last, after which the DML writes to the B+Tree. */
function apply(trace: Trace): string {
  if (trace.index.isCorrupted) return fail(trace);
  const { blocks, applied, memory } = trace.rowLog;
  if (applied < blocks.length) {
    if (!blocks[applied].filter(isOfIndex).every((record) => applyRecord(trace, record, "file"))) return FAILED;
    trace.set({ rowLog: { ...trace.rowLog, applied: applied + 1 } });
    const last = trace.frames.at(-1);
    if (last !== undefined) last.server = trace.server;
    return "一時ファイルのブロックを 1 つ適用した";
  }
  if (!memory.filter(isOfIndex).every((record) => applyRecord(trace, record, "memory"))) return FAILED;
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
    note: "テーブル t を使っているほかのトランザクションが終わるのを待ってから指示する",
    rules: [{ rule: "inplace-phases" }],
  });
  if (trace.index.isCorrupted) {
    trace.set({ failedAt: "commit", next: "roll back" });
    trace.show({
      text: "インデックスの破損の印を見て、DDL が重複のエラーで失敗する",
      note: `本体の段の後に、${trace.index.markedBy === "DML" ? "DML で" : "ロールバックで"}一意のキーが重なったので、印が付いている。DDL が失敗しても、テーブルの行は変わらない`,
      rules: [{ rule: "mark-duplicate-key" }],
      focus: { parts: ["index"] },
    });
    return FAILED;
  }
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
  trace.set({ buildFile: undefined, ddlLog: trace.server.ddlLog.map((record) => ({ ...record, state: "left" })) });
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

type Steps = Record<Going, (trace: Trace) => string>;

const OF_INDEX: Steps = {
  prepare,
  scan,
  sort,
  load,
  flush,
  apply,
  commit,
  "roll back": rollBack,
};
const OF_TABLE: Steps = {
  prepare: prepareTable,
  scan,
  sort,
  load: loadTable,
  flush,
  apply: applyTable,
  commit: commitTable,
  "roll back": rollBackTable,
};
/** The scan loads the clustered index at once, and the later steps make the index on c. */
const OF_BOTH: Steps = { ...OF_TABLE, scan: scanAndLoad, load };

function stepsOf(statement: Statement): Steps {
  if (!isRebuild(statement)) return OF_INDEX;
  return isUnique(statement) ? OF_BOTH : OF_TABLE;
}

/** Takes the DDL one step further. */
export function advance(trace: Trace): string {
  const { next, statement } = trace.server;
  if (next === "committed" || next === "rolled back") return "";
  return stepsOf(statement)[next](trace);
}

const NEXT_TEXTS: Record<Next, string> = {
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

/** What the button of the DDL says for the step that comes next. */
export function nextText({ next, statement }: Server): string {
  if (next === "load" && statement === "add column") return "走査した順に一括ロードする";
  if (next === "scan" && statement === "add column and unique index")
    return "走査した順に行を一括ロードし、c のエントリーを集める";
  return NEXT_TEXTS[next];
}
