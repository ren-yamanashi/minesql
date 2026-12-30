import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { EXTENT, SMALL_RESERVE } from "../scale";
import { extentsOverLimit, freeExtents, usedIn } from "../space";
import { extendFile, extendTo } from "./extend";
import type { Trace } from "./trace";

export type ReserveKind = "normal" | "cleanup";
export const kindText: Record<ReserveKind, string> = { normal: "通常", cleanup: "片付け" };

/** The extents that an operation of the kind leaves for others. */
export const keptExtents = (size: number, kind: ReserveKind): number =>
  kind === "cleanup" ? 0 : 2 + Math.floor((Math.floor(size / EXTENT) * 2) / 200);

/** Makes room for a few pages in a file smaller than an extent, where no extent is counted. */
function reservePages(trace: Trace): boolean {
  const { size } = trace.space;
  const used = usedIn(trace.space, 0);
  const needed = used + SMALL_RESERVE;
  const isEnough = needed <= size;
  const isReserved = isEnough || extendTo(trace, needed);
  trace.show({
    text: isReserved ? "ページ数で空きを確かめる" : "ファイルを伸ばせないので、予約は失敗する",
    note: `ファイルは ${size} ページで、1 extent (${EXTENT} ページ) に満たない。使用中の ${used} + 要る ${SMALL_RESERVE} = ${needed} ページ${isEnough ? "は、ファイルに収まる" : isReserved ? "まで、ファイルを伸ばす" : "が、ファイルに収まらない"}`,
    rules: [{ rule: "reserve-small" }],
    focus: { part: "size" },
  });
  return isReserved;
}

/** Reserves the extents after extending the file as often as it needs, and gives whether it could. */
export function reserveExtents(trace: Trace, kind: ReserveKind, need: number, why: RuleRef): boolean {
  if (trace.space.size < EXTENT) return reservePages(trace);
  for (;;) {
    const { space } = trace;
    const [free, kept, held] = [freeExtents(space), keptExtents(space.size, kind), space.reserved ?? 0];
    trace.show({
      path: visits("reserve-extents", "estimate", "decide-keep"),
      text: "空き extent の数と、残しておく数を求める",
      note: `空き extent の数は、FREE リストの ${space.lists.free.length} + フリーリミットより先の ${extentsOverLimit(space)} = ${free}。${kindText[kind]}の操作が残しておく数は ${kept}`,
      rules: [why, { rule: "free-extent-count" }, { rule: "reserve-kinds", part: `rows.${kindText[kind]}` }],
      focus: { part: "reserved", extents: space.lists.free },
    });
    const isShort = kind === "normal" && free <= kept + need;
    const isOver = held + need > free;
    if (!isShort && !isOver) {
      trace.space = { ...space, reserved: held + need };
      trace.show({
        path: visits("reserve-extents", "is-short:no", "is-over:no", "add"),
        text: `${need} extent を予約する`,
        note: `${kind === "normal" ? `空きの ${free} は、残しておく ${kept} + 要る ${need} より多い。` : ""}予約済みの ${held} + 要る ${need} は、空きの ${free} を超えない`,
        focus: { part: "reserved" },
      });
      return true;
    }
    const path = isShort
      ? visits("reserve-extents", "is-short:yes")
      : visits("reserve-extents", "is-short:no", "is-over:yes");
    if (!extendFile(trace, path)) return false;
  }
}

/** Gives back what the operation of the reader reserved. */
export function release(trace: Trace): void {
  const held = trace.space.reserved ?? 0;
  trace.space = { ...trace.space, reserved: undefined };
  trace.show({
    text: "予約した数を戻す",
    note: held === 0 ? "ページ数で確かめた予約なので、戻す extent は無い" : `予約済みの数を ${held} から 0 に戻す`,
    rules: [{ rule: "reserve-extents" }],
    focus: { part: "reserved" },
  });
  trace.end("予約した操作が終わり、予約済みの数は 0 になる");
}

/** The reservation that the reader makes for the requests after it. */
export function reserve(trace: Trace, kind: ReserveKind, need: number): void {
  if (!reserveExtents(trace, kind, need, { rule: "reserve-extents" })) {
    trace.end("予約は失敗し、操作はテーブルスペースの満杯のエラーになる");
    return;
  }
  const isByPages = trace.space.reserved === undefined;
  if (isByPages) trace.space = { ...trace.space, reserved: 0 };
  const last = trace.frames.at(-1);
  if (last !== undefined) last.space = trace.space;
  trace.end(
    isByPages
      ? "要るページがファイルに収まる。この後の要求は、予約した操作の一部になる"
      : `${need} extent を予約した。この後の要求は、予約した操作の一部になる`,
  );
}
