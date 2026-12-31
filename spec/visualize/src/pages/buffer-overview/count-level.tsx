import { PANEL } from "../overview/map/nest";
import { Arrowhead, ARROW } from "./arrowhead";
import { COUNT, type Row, rowsOf, TILE } from "./count-figure";
import { HintedName } from "./hinted-name";
import { COUNT_TITLE, pool } from "./levels";
import { partTexts } from "./parts";
import "./count-level.css";
import "./pool-level.css";

const rows = rowsOf(pool);

const FRAME = { x: COUNT.x - 14, y: 112, width: COUNT.width + 28 };
const READER = { x: 880, width: 200, height: 56 };
const NOTES = { x: 40, step: 22 };

function RowView({ index, middle, tiles, count }: Row) {
  return (
    <g>
      <text className="buffer-count-text is-index" x={40} y={middle + 5}>{`インデックス ID ${index}`}</text>
      {tiles.map(({ id, page, isLeaf, box }) => (
        <g key={id} className={`buffer-pool-piece${isLeaf ? "" : " is-empty"}`}>
          <rect {...box} rx="5" />
          <text className="is-small" x={box.x + TILE.width / 2} y={box.y + 18}>{`ブロック ${id}`}</text>
          <text className="is-main" x={box.x + TILE.width / 2} y={box.y + 39}>{`ページ ${page}`}</text>
          {!isLeaf && (
            <text className="buffer-count-off" x={box.x + TILE.width / 2} y={box.y + 56}>
              数えない
            </text>
          )}
        </g>
      ))}
      <g className="buffer-flow">
        <path d={`M${COUNT.x - 54} ${middle} H${COUNT.x - 6}`} markerEnd={ARROW} />
      </g>
      <g className="buffer-pool-piece is-cell">
        <rect y={middle - COUNT.height / 2} {...COUNT} rx="5" />
        <text className="buffer-count-number" x={COUNT.x + COUNT.width / 2} y={middle + 6}>
          {count}
        </text>
      </g>
    </g>
  );
}

/** Inside the page counts: the pages of the pool by their indexes, the number of leaf pages of each, and who reads the numbers. */
export function CountLevel() {
  const last = rows.at(-1)?.middle ?? 0;
  const first = rows[0]?.middle ?? 0;
  const frame = { ...FRAME, height: last + TILE.height / 2 + 14 - FRAME.y };
  const middle = (first + last) / 2;
  const notes = last + TILE.height / 2 + 62;
  return (
    <>
      <p className="buffer-level-lead">{partTexts[COUNT_TITLE]}</p>
      <svg className="buffer-pool buffer-count" viewBox={`0 0 ${PANEL.width} ${PANEL.height}`} aria-label={COUNT_TITLE}>
        <Arrowhead />
        <rect className="buffer-count-frame" {...frame} rx="8" />
        <text className="buffer-count-text is-middle" x={FRAME.x + FRAME.width / 2} y={FRAME.y + 20}>
          リーフページの数
        </text>
        {rows.map((row) => (
          <RowView key={row.index} {...row} />
        ))}
        <rect className="buffer-pool-thread" y={middle - READER.height / 2} {...READER} rx="8" />
        <HintedName name="オプティマイザ" x={READER.x + READER.width / 2} y={middle + 6} isCentered />
        <g className="buffer-flow">
          <path d={`M${READER.x - 2} ${middle} H${FRAME.x + FRAME.width + 6}`} markerEnd={ARROW} />
          <text className="is-middle" x={(READER.x + FRAME.x + FRAME.width) / 2} y={middle - 8}>
            インデックスのページ数を読む
          </text>
        </g>
        {[
          "リーフページを読み込むと、そのインデックスのページ数が 1 増える",
          "リーフページを追い出すと、そのインデックスのページ数が 1 減る",
          "破線のブロックのページは、リーフページでないので数えない",
          "どのページがどのインデックスのページかは、この図のための例",
        ].map((note, at) => (
          <text key={note} className="buffer-count-text is-note" x={NOTES.x} y={notes + at * NOTES.step}>
            {note}
          </text>
        ))}
      </svg>
    </>
  );
}
