import { blockOf, isDirty } from "../buffer-operate/pool";
import type { Box } from "../../map/view";
import { useRoute } from "../../route/route";
import { CLEANER_BOX, LIST_BOXES, LIST_TITLES, type ListName, LISTS, placeHref, pool, POOL } from "./levels";
import { listLines, partTexts } from "./parts";

const styleOf = ({ x, y, width, height }: Box) => ({ left: x, top: y, width, height });

const found = Object.entries(pool.table).filter(([, block]) => block !== undefined);

/** What each list holds, in its order. */
const holds: Record<ListName, { text: string; block?: number }[]> = {
  table: found.map(([page, block]) => ({ text: `ページ ${page} → ブロック ${block}` })),
  lru: pool.lru.map((block) => ({ text: `ブロック ${block}`, block })),
  free: pool.free.map((block) => ({ text: `ブロック ${block}`, block })),
  flush: pool.flush.map((block) => ({ text: `ブロック ${block}`, block })),
};

/** Inside the pool: the table that finds a block, the three lists that hold the blocks, and the thread that writes. */
export function PoolLevel() {
  const route = useRoute();
  return (
    <>
      <p className="buffer-level-lead">
        {partTexts["バッファプール"]}。ブロック (ページ 1 枚分のメモリの枠)
        を、ページが入っていなければフリーリストに、入っていれば LRU リストに並べる。そのうちダーティーページ
        (変更されたページ) のブロックは、フラッシュリストにも並ぶ
      </p>
      {LISTS.map((list) => (
        <div key={list} className="buffer-list" style={styleOf(LIST_BOXES[list])}>
          <a href={placeHref(route, [POOL, list])} aria-label={`${LIST_TITLES[list]}の中`} />
          <header>
            <h3>{LIST_TITLES[list]}</h3>
            <p>{listLines[list]}</p>
          </header>
          <ol>
            {holds[list].map(({ text, block }) => (
              <li key={text} className={block !== undefined && isDirty(blockOf(pool, block)) ? "is-dirty" : undefined}>
                {text}
              </li>
            ))}
          </ol>
        </div>
      ))}
      <div className="buffer-list is-thread" style={styleOf(CLEANER_BOX)}>
        <header>
          <h3>ページクリーナー</h3>
          <p>{partTexts["ページクリーナー"]}</p>
        </header>
      </div>
    </>
  );
}
