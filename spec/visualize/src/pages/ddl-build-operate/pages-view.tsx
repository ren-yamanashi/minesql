import { useId } from "react";
import {
  BAR_HEIGHT,
  type Box,
  CELL_HEIGHT,
  cellsOf,
  layoutOf,
  PAGE_HEIGHT,
  TITLE_HEIGHT,
  WIDTH,
  widthOf,
} from "./layout";
import { EMPTY_FREE } from "./scale";
import { entryText, type Kind, orderText, type Page, pagesAt, type Server } from "./server";
import { reservedSpace } from "./simulate/space";
import type { Focus } from "./simulate/trace";

const STATES: Record<Page["state"], string> = {
  filling: "is-filling",
  "in flush list": "is-listed",
  written: "is-written",
};

type PageProps = { page: Page; box: Box; kind: Kind; reserved: number; isRoot: boolean; focus: Focus };

function PageView({ page, box, kind, reserved, isRoot, focus }: PageProps) {
  const isAt = focus.pages?.includes(page.no) ?? false;
  const isEmptyRoot = isRoot && page.records.length === 0;
  const title = isRoot ? "ルート" : page.level === 0 ? "リーフ" : `レベル ${page.level}`;
  const cells = cellsOf(page, box, kind);
  return (
    <g transform={`translate(${box.x} ${box.y})`}>
      <rect
        className={`operate-node ${isEmptyRoot ? "is-rest" : STATES[page.state]}${isAt ? " is-focused" : ""}`}
        x="-2"
        y="-2"
        width={box.width + 4}
        height={PAGE_HEIGHT + 4}
        rx="5"
      />
      <text className="operate-node-title" x="6" y={TITLE_HEIGHT - 5}>
        {`${title} ページ ${page.no}${isEmptyRoot ? " (空)" : ""}`}
      </text>
      {cells.map(({ record: { entry, child, size }, x, width }, at) => (
        <g key={child ?? (entry === "min" ? entry : entry.key)} transform={`translate(${x} ${TITLE_HEIGHT})`}>
          <title>
            {entry === "min" ? "どのキーよりも小さい" : entryText(kind, entry)}
            {child !== undefined && ` → ページ ${child}`} ({size} バイト)
          </title>
          <rect
            className={`operate-cell${focus.added === page.no && at === cells.length - 1 ? " is-changed" : ""}`}
            width={width}
            height={CELL_HEIGHT}
          />
          <text className="ddl-build-key" x={width / 2} y={CELL_HEIGHT / 2}>
            {entry === "min" ? "最小" : orderText(kind, entry)}
          </text>
        </g>
      ))}
      {!isEmptyRoot && (
        <g transform={`translate(0 ${TITLE_HEIGHT + CELL_HEIGHT})`}>
          <rect className="ddl-build-free" width={box.width} height={BAR_HEIGHT} />
          <rect
            className="ddl-build-reserved"
            x={box.width - widthOf(reserved, box)}
            width={widthOf(reserved, box)}
            height={BAR_HEIGHT}
          />
          <rect className="ddl-build-used" width={widthOf(EMPTY_FREE - page.free, box)} height={BAR_HEIGHT} />
        </g>
      )}
    </g>
  );
}

type PointersProps = { page: Page; kind: Kind; boxes: ReadonlyMap<number, Box>; arrow: string };

/** The lines from the node pointers of a page to the pages below it. */
function Pointers({ page, kind, boxes, arrow }: PointersProps) {
  const from = boxes.get(page.no);
  if (from === undefined) return null;
  return cellsOf(page, from, kind).map(({ record: { child }, x, width }) => {
    const to = child === undefined ? undefined : boxes.get(child);
    if (to === undefined) return null;
    const [x1, y1] = [from.x + x + width / 2, from.y + PAGE_HEIGHT + 2];
    const [x2, y2] = [to.x + to.width / 2, to.y - 4];
    const middle = (y1 + y2) / 2;
    return (
      <path
        key={child}
        className="operate-line"
        d={`M ${x1} ${y1} C ${x1} ${middle} ${x2} ${middle} ${x2} ${y2}`}
        markerEnd={arrow}
      />
    );
  });
}

/** The line from a page to the next one of its level, which each of the two has the number of. */
function Sibling({ page, server: { pages }, boxes }: { page: Page; server: Server; boxes: ReadonlyMap<number, Box> }) {
  const from = boxes.get(page.no);
  const next = pagesAt({ pages }, page.level).find(({ no }) => no > page.no);
  const to = next && boxes.get(next.no);
  if (from === undefined || to === undefined) return null;
  return <path className="operate-line" d={`M ${from.x + from.width + 2} ${from.y + PAGE_HEIGHT / 2} H ${to.x - 2}`} />;
}

/** The pages of the new B+Tree by their levels, with the page of the root at the top. */
export function PagesView({ server, focus }: { server: Server; focus: Focus }) {
  const id = useId();
  const { kind, pages, root } = server;
  const { boxes, height } = layoutOf(server);
  const all = [root, ...pages];
  return (
    <svg className="ddl-build-pages" viewBox={`0 0 ${WIDTH} ${height}`} role="img" aria-label="作る B+Tree">
      <defs>
        <marker
          id={id}
          className="operate-arrow"
          viewBox="0 0 8 8"
          refX="6"
          refY="4"
          markerWidth="8"
          markerHeight="8"
          markerUnits="userSpaceOnUse"
          orient="auto"
        >
          <path d="M 0 0 L 8 4 L 0 8 z" />
        </marker>
      </defs>
      {all.map((page) => {
        const box = boxes.get(page.no);
        if (box === undefined) return null;
        return (
          <PageView
            key={page.no}
            page={page}
            box={box}
            kind={kind}
            reserved={reservedSpace(server)}
            isRoot={page === root}
            focus={focus}
          />
        );
      })}
      {pages.map((page) => (
        <Sibling key={page.no} page={page} server={server} boxes={boxes} />
      ))}
      {all.map((page) => (
        <Pointers key={page.no} page={page} kind={kind} boxes={boxes} arrow={`url(#${id})`} />
      ))}
    </svg>
  );
}
