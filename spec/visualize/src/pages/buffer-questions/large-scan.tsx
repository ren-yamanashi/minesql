import type { Answer } from "../questions/answer";
import { invariantOf, lookupOf, reasonOf } from "./model-values";
import { Box, Bracket, Flow, Label, Picture } from "./shapes";
import { ValueTable } from "./tables";

const rule = invariantOf("large-scan");

/** The blocks of an LRU list from its head, the first ones in the New Sublist. */
const LENGTH = 8;
const NEW_LENGTH = 5;
/** The blocks of the pages asked for, one in each sublist. */
const ASKED = { new: 3, old: 6 };

const CELL = { width: 52, height: 32, step: 58, left: 18, y: 78 };
const cellX = (at: number): number => CELL.left + at * CELL.step;
const middleOf = (at: number): number => cellX(at) + CELL.width / 2;
const endOf = (at: number): number => cellX(at) + CELL.width;

/** The ways to the head of the list, the one of the Old Sublist above the other. */
const WAYS = [
  { from: ASKED.old, y: 34, to: 32, moves: "昇格させる" },
  { from: ASKED.new, y: 56, to: 44, moves: "先頭へ動かす" },
];

/** An LRU list with a block asked for in each sublist, and whether an access moves them to its head. */
function LargeScan({ isMarked }: { isMarked: boolean }) {
  const below = CELL.y + CELL.height + 8;
  return (
    <Picture width={500} height={172} label="要求されたページのブロックが、LRU リストの中で動くか">
      <Label x={490} y={14} text="LRU リスト (左が先頭、右が末尾)" anchor="end" isMuted />
      {WAYS.map(({ from, y, to, moves }) => (
        <Flow
          key={from}
          d={`M${middleOf(from)} ${CELL.y} V${y} H${to} V${CELL.y - 3}`}
          text={isMarked ? `✕ ${moves}` : `条件を満たせば、${moves}`}
          x={(middleOf(from) + to) / 2}
          y={y - 6}
          isStruck={isMarked}
        />
      ))}
      {Array.from({ length: LENGTH }, (_, at) => {
        const isAsked = at === ASKED.new || at === ASKED.old;
        return (
          <Box
            key={at}
            x={cellX(at)}
            y={CELL.y}
            width={CELL.width}
            height={CELL.height}
            lines={isAsked ? ["要求"] : []}
            kind={at < NEW_LENGTH ? "memory" : "plain"}
            isMarked={isAsked}
          />
        );
      })}
      <Bracket from={cellX(0)} to={endOf(NEW_LENGTH - 1)} y={below} isBelow />
      <Label x={(cellX(0) + endOf(NEW_LENGTH - 1)) / 2} y={below + 18} text="New Sublist" />
      <Bracket from={cellX(NEW_LENGTH)} to={endOf(LENGTH - 1)} y={below} isBelow />
      <Label x={(cellX(NEW_LENGTH) + endOf(LENGTH - 1)) / 2} y={below + 18} text="Old Sublist" />
      <Label
        x={10}
        y={164}
        text={`要求: ${isMarked ? rule.on : "指定を付けずに要求されたページのブロック"}`}
        anchor="start"
        isMuted
      />
    </Picture>
  );
}

export const largeScan: Answer = {
  lead: (
    <div className="buffer-qa-lead">
      <p>{lookupOf("large-scan-reads").name}</p>
      <ValueTable rule="large-scan-reads" />
    </div>
  ),
  ask: "ページの要求に、「大きな走査の一部」という指定が付いているか",
  cases: [
    {
      id: "marked",
      when: "指定が付いている",
      then: rule.statement,
      figure: <LargeScan isMarked />,
      effect: `${reasonOf("large-scan")}ため`,
      details: [{ rule: "large-scan" }, { rule: "large-scan-reads" }],
    },
    {
      id: "unmarked",
      when: "指定が付いていない",
      then: "アクセスがあると、ブロックを動かすかを判定する",
      figure: <LargeScan isMarked={false} />,
      effect: "Old Sublist のブロックは昇格、New Sublist のブロックは先頭への移動を判定する",
      details: [{ rule: "promote-old" }, { rule: "move-new" }],
    },
  ],
  common: [],
};
