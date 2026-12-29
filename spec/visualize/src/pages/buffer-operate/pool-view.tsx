import { BlockView } from "./block-view";
import { BLOCK, HEIGHT, placeBlocks, readyPlace, ROW, ROWS, WIDTH } from "./place";
import { isUntouchedAhead, type Pool } from "./pool";
import { Files } from "./pool-files";
import { FlushList, FreeList, LruList, type NameProps, type NameView, PageTable } from "./pool-rows";
import type { Focus, Part } from "./simulate/trace";
import "./pool-view.css";

export const PlainName = ({ name, x, y, isCentered = false }: NameProps) => (
  <text className={`pool-name${isCentered ? " is-centered" : ""}`} x={x} y={y}>
    {name}
  </text>
);

/** The tag of a block that the read-ahead read a page into and no thread has accessed yet. */
export const AHEAD_TAG = "先読み";

const BANDS: { part: Part; y: number; height: number }[] = [
  { part: "table", y: ROWS.table - 6, height: 52 },
  { part: "lru", y: ROWS.lru - 34, height: BLOCK.height + 58 },
  { part: "free", y: ROWS.free - 6, height: BLOCK.height + 26 },
  { part: "flush", y: ROWS.flush - 6, height: 52 },
];

type Props = {
  pool: Pool;
  focus?: Focus;
  /** Draws the names of the parts, for a page that says more about them than their names. */
  Name?: NameView;
};

/** The blocks of the pool in the rows of the lists that hold them, over the files on disk. */
export function PoolView({ pool, focus = {}, Name = PlainName }: Props) {
  const places = placeBlocks(pool);
  return (
    <div className="pool">
      <dl className="pool-counters">
        <dt>時計</dt>
        <dd>{pool.clock} 秒</dd>
        <dt>追い出した回数</dt>
        <dd>{pool.evictions}</dd>
        <dt>ページクリーナーへの要求</dt>
        <dd>{pool.isWoken ? "あり" : "なし"}</dd>
      </dl>
      <svg className="pool-picture" viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img" aria-label="バッファプールの状態">
        {BANDS.map(({ part, y, height }) => (
          <rect
            key={part}
            className={`pool-band${focus.parts?.includes(part) ? " is-focused" : ""}`}
            x={ROW.x - 4}
            y={y}
            width={ROW.width + 4}
            height={height}
            rx="6"
          />
        ))}
        <PageTable pool={pool} focus={focus} Name={Name} />

        <LruList pool={pool} Name={Name} />
        <FreeList pool={pool} Name={Name} />
        <FlushList pool={pool} focus={focus} Name={Name} />
        <Files pool={pool} focus={focus} Name={Name} />

        {pool.blocks.map((block) => (
          <BlockView
            key={block.id}
            block={block}
            place={places.get(block.id) ?? readyPlace}
            isReady={pool.ready === block.id}
            isFocused={focus.blocks?.includes(block.id) ?? false}
            isScanned={focus.scanned?.includes(block.id) ?? false}
            tag={isUntouchedAhead(block) ? AHEAD_TAG : undefined}
          />
        ))}
      </svg>
    </div>
  );
}
