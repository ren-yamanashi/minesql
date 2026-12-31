import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Part = { lines: string[]; height: number; kind?: "memory" | "dirty" | "off"; isMarked?: boolean };

const WIDTH = 142;
const LEFT = 10;
const RIGHT = 180;
const TOP = 28;
const HEIGHT = 230;

const pageHeader: Part = { lines: ["ページのヘッダーなど"], height: 30 };
const headerOf = (place: string, id: number, isMarked = false): Part => ({
  lines: [place, "undo ログヘッダー", `ID ${id}`],
  height: 60,
  kind: isMarked ? "dirty" : "memory",
  isMarked,
});
const recordsOf = (id: number, height = 36): Part => ({ lines: [`ID ${id} のレコード`], height, kind: "memory" });

const FIRST = "86 バイト目";
const kept = [pageHeader, headerOf(FIRST, 101), recordsOf(101)];

/** The first page of an undo log from its top, with the rest of the page as free. */
function FirstPage({ x, title, parts }: { x: number; title: string; parts: Part[] }) {
  const tops = parts.map((_, at) => TOP + parts.slice(0, at).reduce((sum, { height }) => sum + height, 0));
  const used = parts.reduce((sum, { height }) => sum + height, 0);
  return (
    <>
      <Label x={x} y={18} text={title} anchor="start" />
      {parts.map((part, at) => (
        <Box key={part.lines.join()} x={x} y={tops[at]} width={WIDTH} {...part} height={part.height - 3} />
      ))}
      <Box x={x} y={TOP + used} width={WIDTH} height={HEIGHT - used} lines={["空き"]} kind="off" />
    </>
  );
}

function Overwritten() {
  return (
    <Picture width={340} height={286} label="前の undo ログヘッダーを、同じ位置で上書きする">
      <FirstPage x={LEFT} title="取っておいたページ" parts={kept} />
      <Flow d={`M${LEFT + WIDTH} 86 H${RIGHT - 3}`} />
      <FirstPage x={RIGHT} title="ID 103 が使うとき" parts={[pageHeader, headerOf(FIRST, 103, true)]} />
      <Label x={LEFT} y={278} text="ID 101 の undo ログは残らない" anchor="start" isStrong />
    </Picture>
  );
}

function Added() {
  const parts = [...kept, headerOf("空きだった位置", 103, true)];
  return (
    <Picture width={340} height={286} label="前の undo ログの後ろに、新しい undo ログヘッダーを足す">
      <FirstPage x={LEFT} title="取っておいたページ" parts={kept} />
      <Flow d={`M${LEFT + WIDTH} 180 H${RIGHT - 3}`} />
      <FirstPage x={RIGHT} title="ID 103 が使うとき" parts={parts} />
      <Flow d={`M${RIGHT + WIDTH} 86 h12 V182 H${RIGHT + WIDTH + 3}`} />
      <Label x={LEFT} y={278} text="右端の矢印は「次の undo ログヘッダー」" anchor="start" isStrong />
    </Picture>
  );
}

function NewLog() {
  return (
    <Picture width={340} height={286} label="前の undo ログは使わず、別のページに新しい undo ログを作る">
      <FirstPage
        x={LEFT}
        title="前の undo ログ"
        parts={[pageHeader, headerOf(FIRST, 101), recordsOf(101, HEIGHT - 116)]}
      />
      <FirstPage x={RIGHT} title="新しい undo ログ" parts={[pageHeader, headerOf(FIRST, 103, true)]} />
      <Label x={LEFT} y={278} text="使用量が 3/4 以上なので、取っておかない" anchor="start" isStrong />
    </Picture>
  );
}

export const keptLog: Answer = {
  lead: (
    <p>
      1 ページに収まり、使用量がページの 3/4 未満の undo
      ログは、トランザクションが終わっても取っておく。使うのは、同じロールバックセグメントを割り当てられ、同じ種類の
      undo ログが要るトランザクション。図は undo ログの先頭ページで、ID はトランザクション ID
    </p>
  ),
  ask: "前の undo ログを取っておいたか。取っておいたなら、どの種類か",
  cases: [
    {
      id: "insert",
      when: "取っておいた挿入 undo ログ",
      then: "undo ログヘッダーを上書きして使う",
      figure: <Overwritten />,
      effect: "ロールバックでだけ使うので、前のレコードを捨てる",
      details: [{ rule: "reuse-insert-log" }],
    },
    {
      id: "update",
      when: "取っておいた更新 undo ログ",
      then: "空きの位置に undo ログヘッダーを足して使う",
      figure: <Added />,
      effect: "前の undo ログは、History List につながったまま残る",
      details: [{ rule: "reuse-update-log" }],
      simulation: "取っておいた更新 undo ログを使う",
    },
    {
      id: "not-kept",
      when: "取っておかなかった",
      then: "使わずに、新しい undo ログを作る",
      figure: <NewLog />,
      effect: "前の undo ログは、解放するかパージを待つ",
      details: [{ rule: "allocate-log" }],
      simulation: "大きい undo ログをパージに回すコミット",
    },
  ],
  common: ["log-state-at-end", "header-created"],
};
