import type { Answer } from "../questions/answer";
import { invariantOf, reasonOf } from "./model-values";
import { Box, Bracket, Label, Picture, Stroke } from "./shapes";

/**
 * The LSN of the first modification of each block of a flush list from its head, in MiB above the smallest of the list.
 * Two pairs are out of order, each by less than the window, and the block at the tail does not have the smallest.
 */
const LSNS = [9, 7.5, 5, 5.8, 0, 1.2];
const TAIL = LSNS.length - 1;

const CHIP = { width: 72, height: 30, step: 80, left: 16, y: 28 };
const AXIS = { y: 128, newest: 40, oldest: 470 };

const chipX = (at: number): number => CHIP.left + at * CHIP.step;
const lsnX = (lsn: number): number => AXIS.oldest - (lsn / Math.max(...LSNS)) * (AXIS.oldest - AXIS.newest);

/** The pair in the middle of the list whose order is not that of their LSNs. */
const SWAPPED = [2, 3];

function FlushOrder({ part }: { part: "window" | "tail" }) {
  const { bounds } = invariantOf("flush-order-window");
  const window = `${bounds?.max} ${bounds?.unit}`;
  const smallest = LSNS.indexOf(Math.min(...LSNS));
  const marked = part === "window" ? SWAPPED : [smallest, TAIL];
  const [from, to] = marked.map((at) => lsnX(LSNS[at])).toSorted((a, b) => a - b);
  return (
    <Picture width={500} height={196} label="フラッシュリストの並びと、最初の変更の LSN の順">
      <Label x={CHIP.left} y={16} text="フラッシュリスト (左が先頭、右が末尾)" anchor="start" />
      {LSNS.map((lsn, at) => (
        <g key={lsn}>
          <Box
            x={chipX(at)}
            y={CHIP.y}
            width={CHIP.width}
            height={CHIP.height}
            lines={[`ブロック ${at + 1}`]}
            kind="dirty"
            isMarked={marked.includes(at)}
          />
          <Stroke
            d={`M${chipX(at) + CHIP.width / 2} ${CHIP.y + CHIP.height} L${lsnX(lsn)} ${AXIS.y - 6}`}
            isMarked={marked.includes(at)}
          />
          <Stroke d={`M${lsnX(lsn)} ${AXIS.y - 6} v12`} isMarked={marked.includes(at)} />
        </g>
      ))}
      <Stroke d={`M${AXIS.newest - 20} ${AXIS.y} H${AXIS.oldest + 10}`} />
      <Bracket from={from} to={to} y={AXIS.y + 16} isBelow />
      {part === "window" ? (
        <Label x={(from + to) / 2} y={AXIS.y + 34} text={`前後する幅は ${window} 以内`} isStrong />
      ) : (
        <Label x={to} y={AXIS.y + 34} text={`末尾は、リスト全体の最小から ${window} 以内`} anchor="end" isStrong />
      )}
      <Label x={250} y={188} text="横の軸は、最初の変更の LSN (左ほど大きく、右ほど小さい)" isMuted />
    </Picture>
  );
}

export const flushOrder: Answer = {
  ask: "リストのどこを見るか",
  cases: [
    {
      id: "window",
      when: "並び全体",
      then: "決まった幅の中で、前後してよい",
      figure: <FlushOrder part="window" />,
      effect: `${reasonOf("flush-order-window")}ため`,
      details: [{ rule: "flush-order-window" }],
    },
    {
      id: "tail",
      when: "末尾のブロック",
      then: "リスト全体の最小の近くにある",
      figure: <FlushOrder part="tail" />,
      effect: "末尾のブロックが、最小の LSN を持つとは限らない",
      details: [{ rule: "tail-near-oldest" }],
    },
  ],
  common: [],
};
