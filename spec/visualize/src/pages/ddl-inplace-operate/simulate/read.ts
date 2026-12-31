import { openIdsOf, type ReadView, type Server, type Usability } from "../server";
import type { Trace } from "./trace";

/** The operations of R. The first one opens its Read View by reading another table. */
export type Read = { kind: "open view" | "read table" | "end reader" };

export const READ_TEXTS: Record<Read["kind"], string> = {
  "open view": "R がほかのテーブルを読み、Read View を作る",
  "read table": "R がテーブル t を読む",
  "end reader": "R が終わる",
};

const hasEnded = ({ next }: Server): boolean => next === "committed" || next === "rolled back";

export function canRead(server: Server, { kind }: Read): boolean {
  if (kind === "open view") return server.reader === undefined;
  return kind === "end reader" ? server.reader !== undefined : hasEnded(server);
}

function viewOf(server: Server): ReadView {
  const open = openIdsOf(server);
  return { lowLimit: server.nextId, upLimit: Math.min(server.nextId, ...open), open };
}

export const viewText = ({ lowLimit, upLimit, open }: ReadView): string =>
  `見えない下限 ${lowLimit}、必ず見える上限 ${upLimit}、一覧 [${open.join(", ")}]`;

/** Whether the Read View sees the transaction, with the condition that says so. */
export function visibilityOf({ lowLimit, upLimit, open }: ReadView, id: number): { isVisible: boolean; why: string } {
  if (id < upLimit) return { isVisible: true, why: `必ず見える上限 ${upLimit} より小さいので、見える` };
  if (id >= lowLimit) return { isVisible: false, why: `見えない下限 ${lowLimit} 以上なので、見えない` };
  if (open.includes(id)) return { isVisible: false, why: "一覧にあるので、見えない" };
  return { isVisible: true, why: `見えない下限 ${lowLimit} より小さく、一覧に無いので、見える` };
}

function openView(trace: Trace, text: string): ReadView {
  const view = viewOf(trace.server);
  trace.set({ reader: { view } });
  trace.show({ text, note: viewText(view), focus: { parts: ["reader"] } });
  return view;
}

/** The index that the read takes: that on c when there is one, and else the clustered index. */
function indexOf({ next, index, createdBy }: Server): Omit<Usability, "isVisible" | "isRowLogIdVisible"> {
  // A failed index is in no definition, so that the read does not choose it
  if (next !== "committed" || index === undefined)
    return { index: "主キー", trxId: createdBy, isFinished: true, isIntact: true };
  const { trxId, rowLogId, state, isCorrupted } = index;
  return { index: "c のインデックス", trxId, rowLogId, isFinished: state === "完了", isIntact: !isCorrupted };
}

const IN_MYSQL =
  "MySQL は、行ログの最大の ID だけで判定するので、この読み取りにインデックスを使う。R が Read View を作った後の削除を、行ログから適用していれば、R は、削除された行をインデックスで読めない";

function readTable(trace: Trace): string {
  const view = trace.server.reader?.view ?? openView(trace, "R の最初の読み取りなので、Read View を作る");
  const found = indexOf(trace.server);
  const { index, trxId, rowLogId, isFinished, isIntact } = found;
  const { isVisible, why } = visibilityOf(view, trxId);
  const logged = rowLogId === undefined ? undefined : visibilityOf(view, rowLogId);
  const isRowLogIdVisible = logged?.isVisible ?? true;
  const isUsable = isFinished && isIntact && isVisible && isRowLogIdVisible;
  trace.set({ reader: { view, usability: { ...found, isVisible, isRowLogIdVisible } } });
  const notes = [`作ったトランザクションの ID ${trxId} は、${why}`];
  if (logged !== undefined) notes.push(`行ログの最大の ID ${rowLogId} は、${logged.why}`);
  // With a smaller ID in the row log, MySQL judges by the ID of the DDL as MineSQL does
  if (!isVisible && logged?.isVisible && rowLogId !== undefined && rowLogId > trxId) notes.push(IN_MYSQL);
  trace.show({
    text: `${index}を使えるかを判定する`,
    note: notes.join("。"),
    rules: [{ rule: "usable-index", part: `rows.${isUsable ? 1 : 2}` }],
    focus: { parts: ["reader"] },
  });
  if (isUsable) {
    trace.show({ text: `${index}で、テーブルを読む`, focus: { parts: ["table"] } });
    return `R は、${index}でテーブルを読めた`;
  }
  trace.show({
    text: "テーブルの定義が変わったエラーを返す",
    note: "破損の印は無いので、古い Read View では読めないことを表すエラーになる",
    rules: [{ rule: "unusable-index-error", part: "rows.2" }],
    focus: { parts: ["reader"] },
  });
  return "R の読み取りは、テーブルの定義が変わったエラーになった。R を終えて読み直すと、新しい Read View で読める";
}

export function read(trace: Trace, { kind }: Read): string {
  if (kind === "read table") return readTable(trace);
  if (kind === "open view") {
    openView(trace, "R がほかのテーブルを読み、Read View を作る");
    return "R のトランザクションが進行中";
  }
  trace.set({ reader: undefined });
  trace.show({ text: "R が終わる", note: "Read View を閉じる", focus: { parts: ["reader"] } });
  return "R のトランザクションが終わった";
}
