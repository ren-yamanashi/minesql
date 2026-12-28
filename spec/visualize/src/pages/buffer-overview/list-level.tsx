import { BlockView } from "../buffer-operate/block-view";
import { BLOCK, placeBlocks, WIDTH } from "../buffer-operate/place";
import { blockOf } from "../buffer-operate/pool";
import { FlushList, FreeList, LruList, PageTable } from "../buffer-operate/pool-rows";
import { PlainName } from "../buffer-operate/pool-view";
import { useRoute } from "../../route/route";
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
  rowHeight,
} from "./levels";
import { partTexts } from "./parts";

const places = placeBlocks(pool);

/** The parts of a list that its picture names, which the text below the picture explains. */
const partsOf: Partial<Record<ListName, string[]>> = { lru: ["New Sublist", "Old Sublist", "midpoint"] };

/** Inside a list: its row of the picture of the simulation, with the blocks as links to their insides. */
export function ListLevel({ list }: { list: ListName }) {
  const route = useRoute();
  const { top, height } = ROW_VIEWS[list];
  const blocks = blockBoxes(list).map(({ id }) => id);
  return (
    <>
      <div className="pool buffer-row" style={{ left: ROW_PLACE.x, top: ROW_PLACE.y, width: ROW_PLACE.width }}>
        <svg className="pool-picture" viewBox={`0 ${top} ${WIDTH} ${height}`} aria-label={LIST_TITLES[list]}>
          {list === "table" && <PageTable pool={pool} focus={{}} Name={PlainName} />}
          {list === "lru" && <LruList pool={pool} Name={PlainName} />}
          {list === "free" && <FreeList pool={pool} Name={PlainName} />}
          {list === "flush" && <FlushList pool={pool} focus={{}} Name={PlainName} />}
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
        </svg>
      </div>
      <div className="buffer-level-text" style={{ top: ROW_PLACE.y + rowHeight(list) + 28 }}>
        <p>{partTexts[LIST_TITLES[list]]}</p>
        <dl>
          {(partsOf[list] ?? []).map((part) => (
            <div key={part}>
              <dt>{part}</dt>
              <dd>{partTexts[part]}</dd>
            </div>
          ))}
        </dl>
      </div>
    </>
  );
}
