import { CELL_HEIGHT, type Frame as Size, type Placed } from "./layout";
import "./min-hint.css";

const LINES = ["どのキーよりも小さいとする印", "どんなに小さいキーを探しても、左端の子ノードへ降りられる"];

export const MIN_HINT = LINES.join("。");

const WIDTH = 356;
const HEIGHT = 48;

/** What "最小" stands for, right below the record at the place. */
export function MinHint({ at, size }: { at: Placed; size: Size }) {
  const x = Math.max(4, Math.min(at.x, size.width - WIDTH - 4));
  return (
    <g className="operate-min-hint" transform={`translate(${x} ${at.y + CELL_HEIGHT + 6})`}>
      <rect width={WIDTH} height={HEIGHT} rx="6" />
      {LINES.map((line, index) => (
        <text key={line} x="10" y={19 + index * 18}>
          {line}
        </text>
      ))}
    </g>
  );
}
