import { memo } from "react";
import { useRoute } from "../../route/route";
import { Part } from "../overview/part";
import { HintedName } from "./hinted-name";
import { placeHref, POOL, POOL_BOX, size } from "./levels";

const USER = { x: 400, y: 30, width: 200, height: 56 };
const DISK = { x: 60, y: 420, width: 880, height: 120 };
const FILE = { y: 462, width: 240, height: 56 };

/** The files on disk, with what the pool does to each, and how far along its line that text stands to stay clear of the other lines. */
const FILES = [
  {
    name: "redo ログ",
    x: 90,
    does: "ページを書き出す前に、ここへ書く",
    anchor: "end",
    shift: -24,
    near: 0.3,
    isBoth: false,
  },
  {
    name: "二重書き込みファイル",
    x: 380,
    does: "ページの写しを書く",
    anchor: "end",
    shift: -10,
    near: 0.48,
    isBoth: false,
  },
  {
    name: "データファイル",
    x: 670,
    does: "ページを読み込み、書き出す",
    anchor: "start",
    shift: 14,
    near: 0.3,
    isBoth: true,
  },
] as const;

const middle = POOL_BOX.x + POOL_BOX.width / 2;
const bottom = POOL_BOX.y + POOL_BOX.height;

/** The whole picture: what asks the pool for pages, the pool in memory, and the files on disk. */
export const WholeLevel = memo(function WholeLevel() {
  const route = useRoute();
  return (
    <svg className="buffer-whole" viewBox={`0 0 ${size.width} ${size.height}`} aria-label="バッファプールと、その周り">
      <defs>
        <marker
          id="buffer-whole-arrow"
          viewBox="0 0 10 10"
          refX="9"
          refY="5"
          markerWidth="7"
          markerHeight="7"
          orient="auto-start-reverse"
        >
          <path d="M0 0 L10 5 L0 10 z" />
        </marker>
      </defs>

      <rect className="buffer-whole-box" {...USER} rx="6" />
      <HintedName name="B+Tree" x={USER.x + USER.width / 2} y={USER.y + USER.height / 2 + 6} isCentered />
      <path className="buffer-whole-line" d={`M${middle} ${USER.y + USER.height} V${POOL_BOX.y - 3}`} />
      <text x={middle + 12} y={(USER.y + USER.height + POOL_BOX.y) / 2 + 4}>
        ページ ID でページを要求する
      </text>

      <text className="buffer-whole-place" x={POOL_BOX.x - 14} y={POOL_BOX.y + 18}>
        メモリ
      </text>
      <Part {...POOL_BOX} href={placeHref(route, [POOL])}>
        <text className="buffer-whole-pool" x={POOL_BOX.width / 2} y={POOL_BOX.height / 2 + 7}>
          バッファプール
        </text>
      </Part>

      <rect className="buffer-whole-disk" {...DISK} rx="6" />
      <text className="buffer-whole-place is-start" x={DISK.x + 12} y={DISK.y + 22}>
        ディスク
      </text>
      {FILES.map(({ name, x, does, anchor, shift, near, isBoth }) => {
        const to = x + FILE.width / 2;
        const from = middle + (to - middle) / 4;
        return (
          <g key={name}>
            <path
              className={`buffer-whole-line${isBoth ? " is-both" : ""}`}
              d={`M${from} ${bottom + 3} L${to} ${FILE.y - 3}`}
            />
            <text
              className={`is-${anchor}`}
              x={from + (to - from) * near + shift}
              y={bottom + (FILE.y - bottom) * near + 4}
            >
              {does}
            </text>
            <rect className="buffer-whole-box" x={x} {...FILE} rx="6" />
            <HintedName name={name} x={to} y={FILE.y + FILE.height / 2 + 6} isCentered />
          </g>
        );
      })}
    </svg>
  );
});
