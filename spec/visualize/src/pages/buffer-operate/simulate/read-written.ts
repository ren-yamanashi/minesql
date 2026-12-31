import type { RuleRef } from "../../operate/model-text";
import { blockOf, setBlock } from "../pool";
import type { Trace } from "./trace";

export const STAY: RuleRef = { rule: "stay-in-lru-if-pinned" };

/** The title of the step that leaves in the LRU list the blocks that another thread pinned while they were written. */
export const stayText = (stays: number[], freed: number[]): string =>
  freed.length === 0
    ? `Pin が増えたブロック ${stays.join("、")} を、フリーリストへ戻さず LRU リストに残す`
    : `Pin が増えたブロック ${stays.join("、")} を LRU リストに残し、ブロック ${freed.join("、")} をフリーリストへ戻す`;

export const stayNote = (stays: number[]): string =>
  `ブロック ${stays.join("、")} は、書き出しの間に別のスレッドが Pin を増やした。ページを入れたまま LRU リストに残す`;

/** Has another thread read the page of the block, while the page cleaner writes the page from the tail of the LRU list. */
export function readWritten(trace: Trace, id: number): void {
  trace.pool = setBlock(trace.pool, id, { pins: 1 });
  trace.show({
    text: `別のスレッドが、書き出し中のページ ${blockOf(trace.pool, id).page} を読む`,
    note: `ブロック ${id} の Pin を増やし、S ラッチを取る。SX ラッチは S ラッチと両立するので、ページクリーナーの書き出しを待たない。図のブロックには、ページクリーナーの SX ラッチだけを出している`,
    rules: [{ rule: "flush-latch" }, { rule: "pin" }],
    isByOther: true,
    focus: { blocks: [id] },
  });
}

/** Ends the read of the other thread, once the page cleaner has left the block in the LRU list. */
export function leaveWritten(trace: Trace, id: number): void {
  trace.pool = setBlock(trace.pool, id, { pins: 0, latch: undefined });
  trace.show({
    text: `別のスレッドがページ ${blockOf(trace.pool, id).page} を読み終えて、S ラッチを解放し Pin を減らす`,
    note: `ブロック ${id} は、クリーンなページを入れたまま LRU リストに残る`,
    rules: [{ rule: "pin" }],
    isByOther: true,
    focus: { blocks: [id] },
  });
}
