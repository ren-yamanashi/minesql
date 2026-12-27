import type { Frame as Size, Placed } from "./layout";
import { type Latch, TREE } from "./simulate/trace";
import "./latches.css";

type Props = {
  latches: readonly Latch[];
  /** The latches of the frame before, some of which the frame may have released. */
  before: readonly Latch[];
  size: Size;
  /** Undefined for a node that is no longer in the tree. */
  at: (node: string) => Placed | undefined;
};

const NODE_TAG = 72;
const TREE_TAG = 184;
const TAG_HEIGHT = 20;

function Tag({
  latch: { on, mode },
  isReleased,
  size,
  at,
}: { latch: Latch; isReleased: boolean } & Omit<Props, "latches" | "before">) {
  const isTree = on === TREE;
  const node = isTree ? undefined : at(on);
  if (!isTree && node === undefined) return null;
  const width = isTree ? TREE_TAG : NODE_TAG;
  const place = node === undefined ? { x: 1, y: 1 } : { x: node.x + size.nodeWidth - width + 2, y: node.y - 22 };
  return (
    <g className={`operate-latch is-${mode.toLowerCase()}${isReleased ? " is-released" : ""}`}>
      {isTree && (
        <rect className="operate-latch-tree" x="1" y="1" width={size.width - 2} height={size.height - 2} rx="6" />
      )}
      <g transform={`translate(${place.x} ${place.y})`}>
        {/* The animation sets a transform of its own, which would replace the one that places the tag */}
        <g className="operate-latch-tag">
          <rect width={width} height={TAG_HEIGHT} rx="4" />
          <text x={width / 2} y={TAG_HEIGHT / 2}>{`${isTree ? "B+Tree レベルの" : ""}ラッチ (${mode})`}</text>
        </g>
      </g>
    </g>
  );
}

/** A tag on each latched node and on the whole tree. It drops in when the latch is taken, and fades when released. */
export function Latches({ latches, before, size, at }: Props) {
  const released = before.filter(({ on }) => !latches.some((latch) => latch.on === on));
  return [...latches, ...released].map((latch) => (
    <Tag key={`${latch.on} ${latch.mode}`} latch={latch} isReleased={released.includes(latch)} size={size} at={at} />
  ));
}
