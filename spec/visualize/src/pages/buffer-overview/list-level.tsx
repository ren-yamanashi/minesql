import { BlockView } from "../buffer-operate/block-view";
import { BLOCK, placeBlocks, WIDTH } from "../buffer-operate/place";
import { blockOf } from "../buffer-operate/pool";
import { FlushList, FreeList, LruList, PageTable } from "../buffer-operate/pool-rows";
import { useRoute } from "../../route/route";
import { Arrowhead, ARROW } from "./arrowhead";
import { HintedName } from "./hinted-name";
import {
  blockBoxes,
  blockName,
  LIST_TITLES,
  type ListName,
  placeHref,
  pool,
  POOL,
  ROW_PLACE,
  ROW_VIEWS,
} from "./levels";
import { flowsOf } from "./list-flows";
import "../buffer-operate/pool-view.css";

const places = placeBlocks(pool);

/** Inside a list: its row of the picture of the simulation, with what comes into it and goes out of it, and the blocks as links to their insides. */
export function ListLevel({ list }: { list: ListName }) {
  const route = useRoute();
  const { top, height } = ROW_VIEWS[list];
  const blocks = blockBoxes(list).map(({ id }) => id);
  return (
    <div className="pool buffer-row" style={{ left: ROW_PLACE.x, top: ROW_PLACE.y, width: ROW_PLACE.width }}>
      <svg className="pool-picture" viewBox={`0 ${top} ${WIDTH} ${height}`} aria-label={LIST_TITLES[list]}>
        <Arrowhead />
        {list === "table" && <PageTable pool={pool} focus={{}} Name={HintedName} />}
        {list === "lru" && <LruList pool={pool} Name={HintedName} />}
        {list === "free" && <FreeList pool={pool} Name={HintedName} />}
        {list === "flush" && <FlushList pool={pool} focus={{}} Name={HintedName} />}
        {blocks.map((id) => (
          <BlockView
            key={id}
            block={blockOf(pool, id)}
            place={places.get(id) ?? { x: 0, y: 0 }}
            isReady={false}
            isFocused={false}
            isScanned={false}
          />
        ))}
        {blocks.map((id) => (
          <a key={id} href={placeHref(route, [POOL, list, blockName(id)])} aria-label={`ブロック ${id} の中`}>
            <rect className="buffer-open" {...places.get(id)} {...BLOCK} rx="6" />
          </a>
        ))}
        {flowsOf(list, pool).map(({ path, x, y, anchor, lines }) => (
          <g key={path} className="buffer-flow">
            <path d={path} markerEnd={ARROW} />
            <text className={`is-${anchor}`} x={x} y={y}>
              {lines.map((line, at) => (
                <tspan key={line} x={x} dy={at === 0 ? 0 : 13}>
                  {line}
                </tspan>
              ))}
            </text>
          </g>
        ))}
      </svg>
    </div>
  );
}
