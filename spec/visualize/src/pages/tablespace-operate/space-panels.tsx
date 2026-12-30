import { PANEL, PANELS } from "./place";
import { extentsOverLimit, reservedPages, type SegmentName, segmentText, type Space, usedPages } from "./space";

const CHIP = { width: 30, height: 20, gap: 5 };
const LABEL = 100;

function Panel({ name, title, isFocused }: { name: keyof typeof PANELS; title: string; isFocused: boolean }) {
  const { y, height } = PANELS[name];
  return (
    <>
      <rect
        className={`tablespace-panel is-${name}${isFocused ? " is-focused" : ""}`}
        x={PANEL.x}
        y={y}
        width={PANEL.width}
        height={height}
        rx="6"
      />
      <text className="tablespace-name" x={PANEL.x + 12} y={y + 21}>
        {title}
      </text>
    </>
  );
}

/** A list of extents, or an array of pages, in its order. */
function Row(props: {
  x?: number;
  y: number;
  name: string;
  items: readonly (number | undefined)[];
  focused: readonly number[];
}) {
  const { x = PANEL.x + 12, y, name, items, focused } = props;
  return (
    <>
      <text x={x} y={y + 14}>
        {name}
      </text>
      {items.length === 0 && (
        <text className="tablespace-note" x={x + LABEL} y={y + 14}>
          空
        </text>
      )}
      {items.map((item, at) => (
        <g
          key={item ?? `slot ${at}`}
          className={`tablespace-chip${item === undefined ? " is-empty" : focused.includes(item) ? " is-focused" : ""}`}
        >
          <rect
            x={x + LABEL + at * (CHIP.width + CHIP.gap)}
            y={y}
            width={CHIP.width}
            height={CHIP.height}
            rx={item === undefined ? 2 : 4}
          />
          <text className="is-middle" x={x + LABEL + at * (CHIP.width + CHIP.gap) + CHIP.width / 2} y={y + 14}>
            {item}
          </text>
        </g>
      ))}
    </>
  );
}

export function SpacePanel({
  space,
  extents,
  isReserving,
}: {
  space: Space;
  extents: readonly number[];
  isReserving: boolean;
}) {
  const { y } = PANELS.space;
  const { free, freeFrag, fullFrag } = space.lists;
  const right = PANEL.x + PANEL.width - 12;
  return (
    <>
      <Panel name="space" title="FSP ヘッダーのリスト (extent の番号)" isFocused={false} />
      <Row y={y + 32} name="FREE" items={free} focused={extents} />
      <Row y={y + 56} name="FREE_FRAG" items={freeFrag} focused={extents} />
      <Row y={y + 80} name="FULL_FRAG" items={fullFrag} focused={extents} />
      <text className={isReserving ? "tablespace-seen" : undefined} x={PANEL.x + 12} y={y + 121}>
        予約済みの extent の数 {space.reserved ?? 0}
      </text>
      <text x={PANEL.x + 180} y={y + 121}>
        フリーリミットより先の数 {extentsOverLimit(space)}
      </text>
      <text className={`is-right${space.isDiskFull ? " tablespace-seen" : ""}`} x={right} y={y + 121}>
        {space.isDiskFull ? "ファイルを伸ばせない" : "ファイルを伸ばせる"}
      </text>
    </>
  );
}

export function SegmentPanel({
  space,
  name,
  isFocused,
  extents,
  pages,
}: {
  space: Space;
  name: SegmentName;
  isFocused: boolean;
  extents: readonly number[];
  pages: readonly number[];
}) {
  const { y } = PANELS[name];
  const segment = space.segments[name];
  return (
    <>
      <Panel name={name} title={`${segmentText[name]} の inode`} isFocused={isFocused} />
      {segment === undefined ? (
        <text className="tablespace-note" x={PANEL.x + 12} y={y + 50}>
          未使用
        </text>
      ) : (
        <>
          <Row y={y + 32} name="frag ページ" items={segment.frags} focused={pages} />
          <Row y={y + 56} name="NOT_FULL" items={segment.notFull} focused={extents} />
          <Row y={y + 80} name="FULL" items={segment.full} focused={extents} />
          <Row x={PANEL.x + 290} y={y + 32} name="FREE" items={segment.free} focused={extents} />
          <text x={PANEL.x + 12} y={y + 121}>
            予約ページ数 {reservedPages(segment)}、使用ページ数 {usedPages(space, segment)}
          </text>
        </>
      )}
    </>
  );
}
