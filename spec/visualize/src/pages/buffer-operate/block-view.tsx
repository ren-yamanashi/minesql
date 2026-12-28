import { BLOCK, type Point } from "./place";
import { type Block, isDirty } from "./pool";

/** What the block is doing or holding, in the words of the picture. */
export function statusOf(block: Block, isReady: boolean): string {
  if (block.io === "read") return "読み込み中";
  if (block.io === "write") return "書き出し中";
  if (block.page === undefined) return isReady ? "読み込み先" : "";
  return isDirty(block) ? "ダーティー" : "クリーン";
}

type Props = {
  block: Block;
  place: Point;
  isReady: boolean;
  isFocused: boolean;
  isScanned: boolean;
};

export function BlockView({ block, place, isReady, isFocused, isScanned }: Props) {
  const classes = [
    "pool-block",
    block.page === undefined && "is-empty",
    isDirty(block) && "is-dirty",
    isScanned && "is-scanned",
    isFocused && "is-focused",
  ];
  const middle = BLOCK.width / 2;
  return (
    <g className={classes.filter(Boolean).join(" ")} style={{ transform: `translate(${place.x}px, ${place.y}px)` }}>
      <rect width={BLOCK.width} height={BLOCK.height} rx="6" />
      <text className="pool-block-id" x={middle} y="15">
        ブロック {block.id}
      </text>
      <text className="pool-block-page" x={middle} y="36">
        {block.page === undefined ? "空" : `ページ ${block.page}`}
      </text>
      <text className="pool-block-status" x={middle} y="53">
        {statusOf(block, isReady)}
      </text>
      {block.pins > 0 && (
        <text className="pool-block-pin" x={middle} y="70">
          Pin {block.pins}
        </text>
      )}
      {block.latch !== undefined && (
        <g className={`pool-latch is-${block.latch.toLowerCase()}`}>
          <rect x="3" y={BLOCK.height + 3} width={BLOCK.width - 6} height="15" rx="3" />
          <text x={middle} y={BLOCK.height + 14}>
            ラッチ ({block.latch})
          </text>
        </g>
      )}
    </g>
  );
}
