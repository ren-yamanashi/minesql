import { BlockView } from "./block-view";
import { BLOCK, HEIGHT, placeBlocks, readyPlace, ROW, ROWS, sublistsOf, type Span, WIDTH } from "./place";
import type { Pool } from "./pool";
import { Files, FlushList, type NameProps, type NameView, PageTable } from "./pool-rows";
import { OLD_MIN_LENGTH } from "./scale";
import type { Focus, Part } from "./simulate/trace";
import "./pool-view.css";

const PlainName = ({ name, x, y, isCentered = false }: NameProps) => (
  <text className={`pool-name${isCentered ? " is-centered" : ""}`} x={x} y={y}>
    {name}
  </text>
);

const BANDS: { part: Part; y: number; height: number }[] = [
  { part: "table", y: ROWS.table - 6, height: 52 },
  { part: "lru", y: ROWS.lru - 34, height: BLOCK.height + 58 },
  { part: "free", y: ROWS.free - 6, height: BLOCK.height + 26 },
  { part: "flush", y: ROWS.flush - 6, height: 52 },
];

function Sublist({ name, span, Name }: { name: string; span: Span; Name: NameView }) {
  return (
    <g className="pool-sublist">
      <path d={`M${span.from + 5} ${ROWS.lru - 6} v-6 H${span.to - 5} v6`} />
      <Name name={name} x={(span.from + span.to) / 2} y={ROWS.lru - 18} isCentered />
    </g>
  );
}

type Props = {
  pool: Pool;
  focus?: Focus;
  /** Draws the names of the parts, for a page that says more about them than their names. */
  Name?: NameView;
};

/** The blocks of the pool in the rows of the lists that hold them, over the files on disk. */
export function PoolView({ pool, focus = {}, Name = PlainName }: Props) {
  const places = placeBlocks(pool);
  const sublists = sublistsOf(pool);
  return (
    <div className="pool">
      <dl className="pool-counters">
        <dt>時計</dt>
        <dd>{pool.clock} 秒</dd>
        <dt>追い出した回数</dt>
        <dd>{pool.evictions}</dd>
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

        <Name name="LRU リスト" x={0} y={ROWS.lru + 17} />
        <text className="pool-note" x="0" y={ROWS.lru + 33}>
          左が先頭、右が末尾
        </text>
        {sublists === undefined ? (
          <text className="pool-note" x={ROW.x + 6} y={ROWS.lru - 14}>
            ブロックが {OLD_MIN_LENGTH} 個になるまで、境目 (midpoint) は無い
          </text>
        ) : (
          <>
            <Sublist name="New Sublist" span={sublists.new} Name={Name} />
            <Sublist name="Old Sublist" span={sublists.old} Name={Name} />
            <line
              className="pool-midpoint"
              x1={sublists.old.from}
              x2={sublists.old.from}
              y1={ROWS.lru - 8}
              y2={ROWS.lru + BLOCK.height + 8}
            />
            <Name name="midpoint" x={sublists.old.from} y={ROWS.lru + BLOCK.height + 21} isCentered />
          </>
        )}

        <Name name="フリーリスト" x={0} y={ROWS.free + 17} />
        <text className="pool-note" x="0" y={ROWS.free + 33}>
          左が先頭
        </text>
        {pool.free.length === 0 && (
          <text className="pool-note" x={ROW.x + 6} y={ROWS.free + 42}>
            空きブロックは無い
          </text>
        )}
        {pool.ready !== undefined && (
          <rect
            className="pool-ready"
            x={readyPlace.x - 4}
            y={readyPlace.y - 4}
            width={BLOCK.width + 8}
            height={BLOCK.height + 8}
            rx="8"
          />
        )}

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
          />
        ))}
      </svg>
    </div>
  );
}
