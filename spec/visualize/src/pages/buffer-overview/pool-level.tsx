import { blockOf, isDirty } from "../buffer-operate/pool";
import { PANEL } from "../overview/map/nest";
import type { Box } from "../../map/view";
import { useRoute } from "../../route/route";
import { Arrowhead, ARROW } from "./arrowhead";
import { HintedName } from "./hinted-name";
import {
  CLEANER_BOX,
  COUNT,
  COUNT_BOX,
  COUNT_TITLE,
  LIST_BOXES,
  LIST_TITLES,
  type ListName,
  LISTS,
  placeHref,
  pool,
  POOL,
} from "./levels";
import { partTexts } from "./parts";
import { arrows, cells, chips, flushLinks, type Link, PAD, tableLinks, tiles } from "./pool-figure";
import "./pool-level.css";

/** What the name of each box says about its order, and whether its name stands above its contents. */
const NOTES: Record<ListName, { note: string; isNarrow?: boolean }> = {
  table: { note: "ページ ID → ブロック" },
  lru: { note: "左が先頭、右が末尾" },
  free: { note: "左上が先頭", isNarrow: true },
  flush: { note: "左が先頭、右が末尾" },
};

function BoxName({ name, note, box, isNarrow = false }: { name: string; note: string; box: Box; isNarrow?: boolean }) {
  const x = box.x + PAD;
  const y = isNarrow ? box.y + 28 : box.y + box.height / 2;
  return (
    <>
      <HintedName name={name} x={x} y={y} />
      <text className="buffer-pool-note" x={isNarrow ? x + 130 : x} y={isNarrow ? y : y + 19}>
        {note}
      </text>
    </>
  );
}

type Line = { main: string; small?: string; state?: string };

function Piece({ box, kind, main, small, state }: Line & { box: Box; kind: string }) {
  const middle = box.x + box.width / 2;
  const top = box.y + (small === undefined ? box.height / 2 + 5 : 18);
  return (
    <g className={`buffer-pool-piece ${kind}`}>
      <rect {...box} rx="5" />
      {small !== undefined && (
        <text className="is-small" x={middle} y={top}>
          {small}
        </text>
      )}
      <text className="is-main" x={middle} y={small === undefined ? top : top + 21}>
        {main}
      </text>
      {state !== undefined && (
        <text className="is-state" x={middle} y={top + 38}>
          {state}
        </text>
      )}
    </g>
  );
}

const pathOf = ({ from, to }: Link): string => `M${from.x} ${from.y} L${to.x} ${to.y}`;

/** Inside the pool: the table that finds a block, the two lists that share the blocks, the list of the changed ones, and the thread that writes. */
export function PoolLevel() {
  const route = useRoute();
  return (
    <>
      <p className="buffer-level-lead">{partTexts["バッファプール"]}</p>
      <svg className="buffer-pool" viewBox={`0 0 ${PANEL.width} ${PANEL.height}`} aria-label="バッファプールの中">
        <Arrowhead />
        {LISTS.map((list) => (
          <a key={list} href={placeHref(route, [POOL, list])} aria-label={`${LIST_TITLES[list]}の中`}>
            <rect className="buffer-pool-list" {...LIST_BOXES[list]} rx="8" />
          </a>
        ))}
        <a href={placeHref(route, [POOL, COUNT])} aria-label={`${COUNT_TITLE}の中`}>
          <rect className="buffer-pool-list" {...COUNT_BOX} rx="8" />
        </a>
        <rect className="buffer-pool-thread" {...CLEANER_BOX} rx="8" />
        {LISTS.map((list) => (
          <BoxName key={list} name={LIST_TITLES[list]} box={LIST_BOXES[list]} {...NOTES[list]} />
        ))}
        <BoxName name="ページクリーナー" note="1 秒ごと" box={CLEANER_BOX} />
        <BoxName name={COUNT_TITLE} note="リーフページの数" box={COUNT_BOX} />
        <g className="buffer-pool-contents">
          {cells.map(({ page, box }) => (
            <Piece
              key={page}
              box={box}
              kind={pool.table[page] === undefined ? "is-cell is-empty" : "is-cell"}
              main={`ページ ${page}`}
            />
          ))}
          {tiles.map(({ id, box }) => {
            const block = blockOf(pool, id);
            const kind = block.page === undefined ? "is-empty" : isDirty(block) ? "is-dirty" : "";
            return (
              <Piece
                key={id}
                box={box}
                kind={kind}
                small={`ブロック ${id}`}
                main={block.page === undefined ? "空" : `ページ ${block.page}`}
                state={isDirty(block) ? "ダーティー" : undefined}
              />
            );
          })}
          {chips.map(({ id, box }) => (
            <Piece
              key={id}
              box={box}
              kind="is-dirty is-chip"
              small={`ブロック ${id}`}
              main={`LSN ${blockOf(pool, id).oldestLsn}`}
            />
          ))}
          {tableLinks.map((link) => (
            <path key={pathOf(link)} className="buffer-pool-link" d={pathOf(link)} markerEnd={ARROW} />
          ))}
          {flushLinks.map((link) => (
            <path key={pathOf(link)} className="buffer-pool-link is-same" d={pathOf(link)} />
          ))}
          {arrows.map(({ path, text, x, y }) => (
            <g key={path} className="buffer-flow">
              <path d={path} markerEnd={ARROW} />
              <text className="is-middle" x={x} y={y}>
                {text}
              </text>
            </g>
          ))}
        </g>
      </svg>
      <ul className="buffer-pool-legend">
        <li>
          <i className="is-link" />
          ページテーブルが引くブロック
        </li>
        <li>
          <i className="is-same" />
          同じブロック (ダーティーページのブロックは、フラッシュリストにも並ぶ)
        </li>
        <li>
          <i className="is-dirty" />
          ダーティーページ (変更されたページ) のブロック
        </li>
        <li>
          <i className="is-empty" />
          ページが入っていないブロック
        </li>
      </ul>
    </>
  );
}
