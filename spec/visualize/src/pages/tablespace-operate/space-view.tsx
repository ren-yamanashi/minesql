import { cellOf, GRID, HEIGHT, WIDTH } from "./place";
import { DISK_EXTENTS, EXTENT } from "./scale";
import type { Focus } from "./simulate/trace";
import { hasDescriptorPage, INODE_PAGE, pagesOf, placeOfExtent, ROOT_PAGE, type Space } from "./space";
import { SegmentPanel, SpacePanel } from "./space-panels";
import "./space-view.css";

const LIST_TEXT = { free: "FREE", notFull: "NOT_FULL", full: "FULL", freeFrag: "FREE_FRAG", fullFrag: "FULL_FRAG" };
const SEGMENT_TEXT = { leaf: "リーフノード用の", branch: "ブランチノード用の" };

/** The list that the extent is in, or why it is in none. */
function whereIs(space: Space, extent: number): string {
  if (extent * EXTENT >= space.size) return "";
  const place = placeOfExtent(space, extent);
  if (place === undefined) return "未初期化";
  return `${"segment" in place ? `${SEGMENT_TEXT[place.segment]} ` : ""}${LIST_TEXT[place.list]}`;
}

/** What the page is for, where its color does not say it. */
function markOf(space: Space, page: number): string {
  if (space.owners[page] === undefined) return "";
  if (page % EXTENT === 0 && hasDescriptorPage(page / EXTENT)) return "記述子";
  return page === INODE_PAGE ? "inode" : page === ROOT_PAGE ? "ルート" : "";
}

function Page({ space, page, isFocused }: { space: Space; page: number; isFocused: boolean }) {
  const { x, y } = cellOf(page);
  const isInFile = page < space.size;
  const state = isInFile ? (space.owners[page] ?? (page < space.limit ? "free" : "unready")) : "outside";
  const mark = markOf(space, page);
  return (
    <g className={`tablespace-page is-${state}${isFocused ? " is-focused" : ""}`}>
      <rect x={x + 1.5} y={y} width={GRID.cell - 3} height={GRID.height} rx="3" />
      {isInFile && (
        <text className="is-middle" x={x + GRID.cell / 2} y={y + (mark === "" ? 17 : 12)}>
          {page}
        </text>
      )}
      {mark !== "" && (
        <text className="is-middle tablespace-mark" x={x + GRID.cell / 2} y={y + 23}>
          {mark}
        </text>
      )}
    </g>
  );
}

/** A line under the last page before the place, which goes up at the side of that page when the row goes on after it. */
function Line({ at, name, kind, isFocused }: Record<"name" | "kind", string> & { at: number; isFocused: boolean }) {
  const rows = Math.floor(at / EXTENT);
  const rest = at % EXTENT;
  const bottom = GRID.y + rows * GRID.row - 3;
  const x = GRID.x + rest * GRID.cell;
  const path =
    rest === 0
      ? `M${GRID.x - 66} ${bottom} H${GRID.right}`
      : `M${GRID.x} ${bottom + GRID.row} H${x} V${bottom} H${GRID.right}`;
  return (
    <g className={`tablespace-line is-${kind}${isFocused ? " is-focused" : ""}`}>
      <path d={path} />
      <text x={GRID.right + 96} y={bottom + (kind === "limit" ? -4 : 13)}>
        {name} {at}
      </text>
    </g>
  );
}

/** The pages of the file by extent, and the lists of the tablespace and of the two segments. */
export function SpaceView({ space, focus = {} }: { space: Space; focus?: Focus }) {
  const { pages = [], extents = [], segment, part } = focus;
  return (
    <div className="tablespace">
      <svg
        viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
        role="img"
        aria-label="テーブルスペースのファイルと、空きを管理するリスト"
      >
        <text className="tablespace-name" x="6" y="20">
          テーブルスペースのファイル (1 行が 1 extent、1 マスが 1 ページ)
        </text>
        {Array.from({ length: DISK_EXTENTS }, (_, extent) => (
          <g key={extent}>
            {extents.includes(extent) && (
              <rect
                className="tablespace-band"
                x="0"
                y={GRID.y + extent * GRID.row - 3}
                width={GRID.right + 134}
                height={GRID.row}
                rx="4"
              />
            )}
            {extent * EXTENT < space.size && (
              <text x="6" y={GRID.y + extent * GRID.row + 17}>
                extent {extent}
              </text>
            )}
            {pagesOf(extent).map((page) => (
              <Page key={page} space={space} page={page} isFocused={pages.includes(page)} />
            ))}
            <text className="tablespace-note" x={GRID.right + 8} y={GRID.y + extent * GRID.row + 17}>
              {whereIs(space, extent)}
            </text>
          </g>
        ))}
        <Line at={space.limit} name="フリーリミット" kind="limit" isFocused={part === "limit"} />
        <Line at={space.size} name="ファイルの端" kind="size" isFocused={part === "size"} />
        <SpacePanel space={space} extents={extents} isReserving={part === "reserved"} />
        <SegmentPanel space={space} name="branch" isFocused={segment === "branch"} extents={extents} pages={pages} />
        <SegmentPanel space={space} name="leaf" isFocused={segment === "leaf"} extents={extents} pages={pages} />
      </svg>
    </div>
  );
}
