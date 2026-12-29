import { BLOCK, type Point } from "./place";
import { type Block, isDirty } from "./pool";

/** Over the top edge of the block, since a block in use has a text on every line inside and its latch below. */
const TAG = { width: 38, height: 13, y: -9 };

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
  /** A short word about the block that its texts do not say, for a picture that has room over the block. */
  tag?: string;
};

export function BlockView({ block, place, isReady, isFocused, isScanned, tag }: Props) {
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
      {tag !== undefined && (
        <g className="pool-tag">
          <rect x={middle - TAG.width / 2} y={TAG.y} width={TAG.width} height={TAG.height} rx="6.5" />
          <text x={middle} y={TAG.y + 10}>
            {tag}
          </text>
        </g>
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
