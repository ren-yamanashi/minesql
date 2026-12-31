import { visits } from "../../operate/simulate/trace";
import { PAGE_CELLS, type RowId, SLOTS } from "../scale";
import {
  type Cell,
  isHeader,
  isLastPageFull,
  type LogKind,
  type Pointer,
  slotOf,
  type UndoLog,
  type UndoRecord,
} from "../server";
import type { Trace } from "./trace";

export const kindText: Record<LogKind, string> = { insert: "挿入 undo ログ", update: "更新 undo ログ" };

const logOf = (trace: Trace, kind: LogKind): UndoLog => {
  const log = slotOf(trace.server, trace.transaction, kind);
  if (log === undefined) throw new Error(`no undo log for ${kind}`);
  return log;
};

const slotNumber = (trace: Trace, kind: LogKind): number => trace.transaction.slots[kind] ?? 0;

function addCell(log: UndoLog, cell: Cell): UndoLog {
  const pages = log.pages.map((page, at) =>
    at === log.pages.length - 1 ? { ...page, cells: [...page.cells, cell] } : page,
  );
  return { ...log, pages };
}

/** Takes the kept undo log of the kind, whose old insertions give way to the new header. */
function reuse(trace: Trace, kind: LogKind, slot: number, kept: UndoLog): void {
  const header = { by: trace.transaction.id };
  const pages = kind === "insert" ? [{ ...kept.pages[0], cells: [] }] : kept.pages;
  trace.setSlot(slot, addCell({ kind, state: "active", pages }, header));
  trace.setTransaction({ slots: { ...trace.transaction.slots, [kind]: slot } });
  trace.show({
    path: visits("modify-row", "is-first-write:yes", "allocate"),
    text: `取っておいた${kindText[kind]}を使う`,
    note:
      kind === "insert"
        ? "コミットした挿入の undo ログレコードは、もう読まれない。undo ログヘッダーを上書きし、ページにあった undo ログレコードを捨てる"
        : "前のトランザクションの undo ログは、History List につながったまま同じページに残る。その後ろに、新しい undo ログヘッダーを足す",
    rules: [
      { rule: "allocate-log", part: "cases.1" },
      { rule: kind === "insert" ? "reuse-insert-log" : "reuse-update-log" },
      { rule: "header-created" },
    ],
    focus: { slots: trace.slotFocus(kind), sessions: [trace.session] },
  });
}

function create(trace: Trace, kind: LogKind): void {
  const { slots, nextPage } = trace.segment;
  const slot = slots.findIndex((log) => log === undefined);
  if (slot < 0) throw new Error("no free slot");
  trace.setSegment({ nextPage: nextPage + 1 });
  trace.setSlot(slot, {
    kind,
    state: "active",
    pages: [{ number: nextPage, cells: [{ by: trace.transaction.id }] }],
  });
  trace.setTransaction({ slots: { ...trace.transaction.slots, [kind]: slot } });
  trace.show({
    path: [
      ...visits("modify-row", "is-first-write:yes", "allocate"),
      ...visits(
        "create-log",
        "choose-slot",
        "create-segment",
        "init-page-header",
        "init-segment-header",
        "write-slot",
        "create-header",
      ),
    ],
    text: `undo スロット ${slot + 1} に、新しい${kindText[kind]}を作る`,
    note: `取っておいた${kindText[kind]}が無い。空きの undo スロットに、先頭ページの番号 ${nextPage} を書く`,
    rules: [{ rule: "allocate-log", part: "otherwise" }, { rule: "slots-per-transaction" }, { rule: "header-created" }],
    focus: { slots: trace.slotFocus(kind), sessions: [trace.session] },
  });
}

/** Whether the transaction has an undo log of the kind, or its rollback segment has a kept one or a free slot. */
export function hasLogFor(trace: Trace, kind: LogKind): boolean {
  if (trace.transaction.slots[kind] !== undefined) return true;
  return trace.segment.slots.some((log) => log === undefined || (log.kind === kind && log.state === "kept"));
}

/** Returns the error of a rollback segment without a free slot, which leaves the row as it is. */
export function refuseLog(trace: Trace, kind: LogKind, row: RowId): void {
  const { segment } = trace.transaction;
  const { slots } = trace.segment;
  // A kept undo log of the kind would have been used, so a kept one is of the other kind
  const other = kindText[kind === "insert" ? "update" : "insert"];
  const hasKept = slots.some((log) => log?.state === "kept");
  trace.show({
    path: [...visits("modify-row", "is-first-write:yes", "allocate"), ...visits("create-log", "choose-slot")],
    text: "空きの undo スロットが無いので、エラーを返す",
    note:
      `取っておいた${kindText[kind]}が無いので、新しく作ろうとする。` +
      `undo テーブルスペース ${segment + 1} のロールバックセグメントは、undo スロットを ${SLOTS} つ持つ。どれも使われている` +
      (hasKept ? `。取っておいた${other}も、undo スロットを使ったままになる` : ""),
    rules: [{ rule: "allocate-log", part: "otherwise" }, { rule: "slots-per-segment" }, { rule: "no-free-slot" }],
    focus: { slots: slots.map((_, slot) => ({ segment, slot })), sessions: [trace.session] },
  });
  trace.end(`エラーを返した。${kindText[kind]}を作れなかったので、行 ${row} は変わっていない`);
}

/** Gives the transaction an undo log of the kind, unless it has one. */
export function allocateLog(trace: Trace, kind: LogKind): boolean {
  if (trace.transaction.slots[kind] !== undefined) return false;
  const slot = trace.segment.slots.findIndex((log) => log?.kind === kind && log.state === "kept");
  const kept = trace.segment.slots[slot];
  if (kept === undefined) create(trace, kind);
  else reuse(trace, kind, slot, kept);
  return true;
}

function addPage(trace: Trace, kind: LogKind): void {
  const { nextPage } = trace.segment;
  const log = logOf(trace, kind);
  trace.setSegment({ nextPage: nextPage + 1 });
  trace.setSlot(slotNumber(trace, kind), { ...log, pages: [...log.pages, { number: nextPage, cells: [] }] });
  trace.show({
    text: `${kindText[kind]}に、ページ ${nextPage} を足す`,
    note: `undo ログレコードが、${PAGE_CELLS} マスを使い切ったページ ${log.pages.at(-1)?.number} に入らない`,
    rules: [{ rule: "add-page" }, { rule: "added-page" }],
    focus: { slots: trace.slotFocus(kind) },
  });
}

/** Writes the undo log record at the end of the undo log, and returns the rollback pointer to it. */
export function writeRecord(trace: Trace, kind: LogKind, record: UndoRecord): Pointer {
  if (isLastPageFull(logOf(trace, kind))) addPage(trace, kind);
  const log = addCell(logOf(trace, kind), record);
  trace.setSlot(slotNumber(trace, kind), log);
  trace.setTransaction({ next: record.no + 1 });
  const page = log.pages[log.pages.length - 1];
  return { kind, segment: trace.transaction.segment, page: page.number, at: page.cells.length - 1 };
}

/** Takes the undone records off the end of both undo logs, and frees the added pages that become empty. */
export function truncateLogs(trace: Trace): void {
  const { next } = trace.transaction;
  for (const kind of ["insert", "update"] as const) {
    const log = slotOf(trace.server, trace.transaction, kind);
    if (log === undefined) continue;
    const pages = log.pages
      .map((page) => ({
        ...page,
        // The records of the transactions before have numbers of their own, and stand before the last header
        cells: page.cells.filter(
          (cell, at) => isHeader(cell) || cell.no < next || page.cells.slice(at + 1).some(isHeader),
        ),
      }))
      .filter(({ cells }, at) => at === 0 || cells.length > 0);
    trace.setSlot(slotNumber(trace, kind), { ...log, pages });
  }
}
