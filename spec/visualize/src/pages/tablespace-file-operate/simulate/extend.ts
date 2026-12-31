import type { RuleRef } from "../../operate/model-text";
import { type DataFile, fileAt, type Memory, SYSTEM, sizeText, UNDO, withFile } from "../disk";
import { LARGE_MIB, MIB, SYSTEM_GROWTH, UNDO_WIDTH, UNDO_WIDTH_MOST } from "../scale";
import type { Trace } from "./trace";

/** The time since the extension before: under 100 milliseconds, or not. */
export type Gap = "quick" | "slow";
export const gapText: Record<Gap, string> = { quick: "50 ミリ秒", slow: "1 秒" };

const rule = (id: string, part?: string): RuleRef => ({ rule: id, part });

/** The width for undo tablespaces in MiB after the change of an extension, with the row of the rule. */
export function undoWidthAfter(width: number, gap: Gap): { width: number; part: string } {
  if (gap === "quick") return { width: Math.min(width * 2, UNDO_WIDTH_MOST), part: "rows.100 ミリ秒未満" };
  return { width: width > UNDO_WIDTH ? width / 2 : width, part: "rows.100 ミリ秒以上" };
}

/** The MiB by which a file of a table of that size in pages grows at a time, with the case of the rule. */
export function tableGrowth(pages: number): { growth: number; part: string } {
  return pages < LARGE_MIB * MIB ? { growth: 1, part: "cases.1" } : { growth: 4, part: "otherwise" };
}

/** Allocates the room, writes zeros to it, and writes the size to the FSP header. */
function grow(trace: Trace, file: DataFile, growth: number): void {
  const before = file.pages as number;
  const pages = before + growth * MIB;
  trace.setDisk(withFile(trace.disk, { ...file, pages }));
  trace.show({
    text: `${growth} MiB の領域を確保してゼロを書き、FSP ヘッダーのページ数を書く`,
    note: `ストレージエンジンは、伸ばす ${growth} MiB の領域を、この時点でファイルに確保し、ゼロを書く。伸ばした後のページ数は ${before} + ${growth * MIB} = ${pages} で、1 MiB (${MIB} ページ) の倍数なので、切り捨てても変わらない。ストレージエンジンは、FSP ヘッダーのページ数を ${pages} にする。`,
    rules: [rule("extend-allocate"), rule("extend-zero-fill"), rule("extend-size-round")],
    focus: { files: [file.path], part: "header" },
  });
  trace.end(`${file.path} が、${sizeText(before)} から ${sizeText(pages)} に伸びた`);
}

export function extendSystem(trace: Trace): void {
  const file = fileAt(trace.disk, SYSTEM) as DataFile;
  trace.show({
    text: `伸ばす幅を決める: ${SYSTEM_GROWTH} MiB`,
    note: `システムテーブルスペースは、今の大きさによらず、一定量の ${SYSTEM_GROWTH} MiB ずつ伸ばす。`,
    rules: [rule("extend-system")],
    focus: { files: [file.path] },
  });
  grow(trace, file, SYSTEM_GROWTH);
}

export function extendUndo(trace: Trace, asked: Gap): void {
  const file = fileAt(trace.disk, UNDO) as DataFile;
  const memory = trace.server.memory as Memory;
  // The simulation takes the first extension of a run as one long after the extension before
  const gap = memory.hasExtendedUndo ? asked : "slow";
  const { width, part } = undoWidthAfter(memory.undoWidth, gap);
  trace.setMemory({ undoWidth: width, hasExtendedUndo: true });
  const since = memory.hasExtendedUndo
    ? `前に伸ばしてから ${gapText[gap]} で、100 ミリ秒${gap === "quick" ? "未満" : "以上"}。`
    : "起動してから最初の伸長なので、前に伸ばしてから 100 ミリ秒以上たっているものとする。";
  const change =
    width !== memory.undoWidth
      ? `undo 用の幅を、${memory.undoWidth} MiB から${gap === "quick" ? " 2 倍" : "半分"}の ${width} MiB にする。`
      : gap === "quick"
        ? `undo 用の幅は ${UNDO_WIDTH_MOST} MiB に達しているので、増やさない。`
        : `undo 用の幅は ${UNDO_WIDTH} MiB で、これより小さくしない。`;
  trace.show({
    text: `undo 用の幅を決める: ${width} MiB`,
    note: since + change,
    rules: [rule("undo-extend-width", part)],
    focus: { files: [file.path], part: "undoWidth" },
  });
  const table = tableGrowth(file.pages as number);
  const growth = Math.max(table.growth, width);
  trace.show({
    text: `伸ばす幅を決める: ${growth} MiB`,
    note: `今の大きさは ${sizeText(file.pages as number)} で、${LARGE_MIB} MiB ${table.part === "cases.1" ? "未満" : "以上"}。テーブルごとのテーブルスペースと同じ規則で決まる幅は、${table.growth} extent (${table.growth} MiB)。undo 用の幅は ${width} MiB。大きい方の ${growth} MiB で伸ばす。`,
    rules: [rule("extend-undo"), rule("extend-ibd", table.part)],
    focus: { files: [file.path], part: "undoWidth" },
  });
  grow(trace, file, growth);
}
