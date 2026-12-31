import type { RuleRef } from "../../operate/model-text";
import { type Visit, visits } from "../../operate/simulate/trace";
import { MAX_FILL } from "../scale";
import {
  compareIn,
  emptyPage,
  type Entry,
  entryText,
  isClustered,
  type Page,
  type PageRecord,
  pagesAt,
  pointerSize,
  type Server,
  topLevel,
} from "../server";
import { type Judgement, judge, reservedSpace } from "./space";
import type { Trace } from "./trace";

const pathOf = ({ kind }: Server): Visit[] =>
  visits("build-index", kind === "same order" ? "load-in-scan-order" : "bulk-load");

const nameOf = (level: number): string => (level === 0 ? "リーフノード" : `レベル ${level} `);

const reservedRule = ({ kind, settings }: Server): RuleRef =>
  settings.fill === MAX_FILL && isClustered(kind)
    ? { rule: "reserved-space", part: "notes.1" }
    : { rule: "reserved-space" };

function lastPage(server: Server, level: number): Page {
  const page = pagesAt(server, level).at(-1);
  if (page === undefined) throw new Error(`no page is at the level ${level}`);
  return page;
}

function allocate(trace: Trace, level: number): void {
  const { pages, root, redo } = trace.server;
  const no = root.no + redo.length + 1;
  const isFirst = pagesAt(trace.server, level).length === 0;
  trace.set({ pages: [...pages, emptyPage(no, level)], redo: [...redo, { kind: "page", no }] });
  const settled: RuleRef[] = isFirst ? [{ rule: "fill-factor" }, reservedRule(trace.server)] : [];
  trace.show({
    level,
    path: pathOf(trace.server),
    text: `${nameOf(level)}の${isFirst ? "最初" : "次"}のページ ${no} を割り当てる`,
    note: isFirst
      ? `このレベルのどのページでも、${reservedSpace(trace.server)} バイトを空けておく`
      : "左隣のページと、互いのページ番号でつなぐ",
    rules: [{ rule: "bulk-load-no-redo", part: "exceptions.1" }, ...settled],
    focus: { pages: [no], parts: ["redo"] },
  });
}

const STAYS: Record<Extract<Judgement["row"], "cases.2" | "otherwise">, string> = {
  "cases.2": "ページにレコードが 2 件そろっていないので、このページに入れる",
  otherwise: "挿入した後の空きが、空けておく量を下回らないので、このページに入れる",
};

function insert(trace: Trace, level: number, record: PageRecord, text: string): void {
  const page = lastPage(trace.server, level);
  const judged = judge(page, record.size, reservedSpace(trace.server));
  if (judged.row === "cases.1" || judged.row === "cases.3") throw new Error(`the page ${page.no} takes no record`);
  trace.setPage(page.no, {
    records: [...page.records, record],
    free: judged.free - judged.size - judged.slots,
    // A page above the leaves is let go after each insert, and the page of the leaves once it is full
    state: level === 0 ? "filling" : "in flush list",
  });
  trace.show({
    level,
    path: pathOf(trace.server),
    text: `${text}、ページ ${page.no} に入れる`,
    note: STAYS[judged.row],
    rules: [{ rule: "next-page", part: judged.row }],
    focus: { pages: record.child === undefined ? [page.no] : [page.no, record.child], added: page.no },
    judged,
  });
}

/** Puts the record at the end of the level, on a next page when the last one takes no more. */
function put(trace: Trace, level: number, record: PageRecord, text: string): void {
  if (pagesAt(trace.server, level).length === 0) allocate(trace, level);
  const page = lastPage(trace.server, level);
  const judged = judge(page, record.size, reservedSpace(trace.server));
  if (judged.row === "cases.1" || judged.row === "cases.3") {
    trace.show({
      level,
      path: pathOf(trace.server),
      text: `ページ ${page.no} を終え、次のページに移る`,
      note:
        judged.row === "cases.1"
          ? `${text}入れるには、空きが足りない`
          : `${text}入れると、空きが、空けておく量を下回る`,
      rules: [{ rule: "next-page", part: judged.row }],
      focus: { pages: [page.no] },
      judged,
    });
    allocate(trace, level);
    endPage(trace, page);
  }
  insert(trace, level, record, text);
}

/** Puts the node pointer to the page, which takes no more records, in the level above. */
function endPage(trace: Trace, { no, level, records }: Page): void {
  trace.setPage(no, { state: "in flush list" });
  const pointer = { entry: records[0].entry, child: no, size: pointerSize(trace.server) };
  // Nothing is to the left of the first page of a level
  const isLeftmost = pagesAt(trace.server, level)[0].no === no;
  const entry = isLeftmost ? "min" : pointer.entry;
  put(trace, level + 1, { ...pointer, entry }, `ページ ${no} へのノードポインタを`);
}

/** The next entry in the order of the index: the first of the memory, or the smallest first one of the files. */
export function nextEntry({ kind, threads }: Server): Entry | undefined {
  const heads = threads.flatMap(({ memory, runs }) => (kind === "same order" ? memory : (runs[0] ?? [])).slice(0, 1));
  return heads.toSorted(compareIn(kind))[0];
}

/** Puts the next entry in the leaves. */
export function load(trace: Trace): string {
  const entry = nextEntry(trace.server);
  if (entry === undefined) throw new Error("no entry is left");
  const { kind, settings } = trace.server;
  const without = (entries: readonly Entry[]) => entries.filter(({ key }) => key !== entry.key);
  const threads = trace.server.threads.map((thread) => ({
    ...thread,
    memory: without(thread.memory),
    runs: thread.runs.map(without),
  }));
  trace.set({ threads });
  put(trace, 0, { entry, size: settings.size }, `${entryText(kind, entry)}${kind === "secondary" ? " " : ""}を`);
  if (nextEntry(trace.server) !== undefined) return "続きのエントリーがある";
  const isOver = threads.every(({ range, read }) => read === range.length);
  trace.set({ next: isOver ? "finish" : "scan" });
  const last = trace.frames.at(-1);
  if (last !== undefined) last.server = trace.server;
  return isOver ? "すべてのエントリーを、リーフノードに入れた" : "メモリが空き、続きを走査できる";
}

/** Puts the pointers to the last page of each level, and makes the page of the top level the root. */
export function finish(trace: Trace): string {
  for (let level = 0; level < topLevel(trace.server); level++) endPage(trace, lastPage(trace.server, level));
  const top = lastPage(trace.server, topLevel(trace.server));
  const { root } = trace.server;
  trace.set({ root: { ...top, no: root.no, state: "in flush list" } });
  trace.show({
    path: pathOf(trace.server),
    text: `最も上のレベルのページ ${top.no} を、ルートのページ ${root.no} にコピーする`,
    note: "ページが 1 つだけのレベルが、最も上のレベルになる",
    rules: [{ rule: "bulk-load-no-redo" }],
    focus: { pages: [top.no, root.no] },
  });
  trace.set({ pages: trace.server.pages.filter(({ no }) => no !== top.no), next: "flush" });
  trace.show({
    path: pathOf(trace.server),
    text: `コピーの元のページ ${top.no} を解放する`,
    note: "B+Tree の形ができた。ページは、まだまとめて書き出していない",
    focus: { pages: [root.no] },
  });
  return `${top.level + 1} つのレベルの B+Tree ができた`;
}
