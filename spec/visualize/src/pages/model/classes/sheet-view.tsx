import { memo, type MouseEvent, type PointerEvent, useState } from "react";
import { href } from "../../../route/route";
import { isFrameLike, type Line } from "./graph";
import {
  FRAME_LEFT,
  HEAD_HEIGHT,
  LABEL_HEIGHT,
  type PlacedBox,
  type PlacedLine,
  ROW_HEIGHT,
  TEXT_LEFT,
} from "./layout";
import { Grips, grabs } from "./grips";
import { markersOf } from "./notation";
import { originOf, type Sheet } from "./sheets";

type Focus = { box?: string; line?: string };

type Props = {
  sheet: Sheet;
  /** The place that the address names, which a link to an item keeps. */
  place?: string;
  /** The item that is shown beside the diagram. */
  item?: string;
  isAround: boolean;
  /** Called for a press in the diagram of the element, while the reader arranges it. */
  onGrab?: (id: string | undefined, event: PointerEvent<SVGGElement>) => void;
};

type Links = Pick<Props, "place" | "item">;

const selected = (one: string | undefined, { item }: Links): string =>
  one !== undefined && one === item ? "is-selected" : "";

/** Opens the details of the item in place of the menu of the browser. */
const showsDetails = (item: string, { place }: Links) => ({
  onContextMenu: (event: MouseEvent) => {
    event.preventDefault();
    window.location.hash = href("model", { in: place, item });
  },
});

const touches = ({ box, line }: Focus, one: Line): boolean =>
  line === one.id || (box !== undefined && [one.from, one.to].includes(box));

function BoxView({ placed, links, onFocus }: { placed: PlacedBox; links: Links; onFocus: (box?: string) => void }) {
  const { box, x, y, width, height } = placed;
  const isFrame = isFrameLike(box);
  const rowAt = (at: number) => y + HEAD_HEIGHT + 4 + ROW_HEIGHT * (at + 0.5);
  const drawn = (
    <>
      {box.hint !== undefined && <title>{box.hint}</title>}
      <rect x={x} y={y} width={width} height={height} rx="4" />
      {!isFrame && <rect className="classes-head" x={x} y={y} width={width} height={HEAD_HEIGHT} rx="4" />}
      <text
        className={`classes-name ${isFrame ? "" : "is-middle"}`}
        x={isFrame ? x + FRAME_LEFT : x + width / 2}
        y={y + HEAD_HEIGHT / 2}
      >
        {box.name}
        {box.look === "frame" && <tspan className="classes-detail"> 詳細を見る</tspan>}
      </text>
      {box.inside.length > 0 && (
        <text className="classes-open" x={x + TEXT_LEFT} y={rowAt(0)}>
          ＋ 中を見る
        </text>
      )}
      {box.inside.map((name, at) => (
        <text key={name} className="classes-inside" x={x + 2 * TEXT_LEFT} y={rowAt(1 + at)}>
          {name}
        </text>
      ))}
    </>
  );
  const className = `classes-box is-${box.look} ${box.inside.length > 0 ? "is-opening" : ""} ${selected(box.item, links)}`;
  const grab = grabs({ kind: "box", id: box.id });
  if (box.item === undefined)
    return (
      <g className={className} {...grab}>
        {drawn}
      </g>
    );
  return (
    <a
      className={className}
      href={href("model", box.inside.length > 0 ? { in: box.id } : { in: links.place, item: box.item })}
      {...showsDetails(box.item, links)}
      {...grab}
      onPointerEnter={() => onFocus(isFrame ? undefined : box.id)}
      onPointerLeave={() => onFocus()}
    >
      {drawn}
    </a>
  );
}

function LineView({ placed, links, onFocus }: { placed: PlacedLine; links: Links; onFocus: (line?: string) => void }) {
  const { line, points, label } = placed;
  const path = points.map(({ x, y }, at) => `${at === 0 ? "M" : "L"} ${x} ${y}`).join(" ");
  const drawn = (
    <g
      className={`classes-line is-${line.kind} ${selected(line.item, links)}`}
      onPointerEnter={() => onFocus(line.id)}
      onPointerLeave={() => onFocus()}
    >
      <path className="classes-hit" d={path} />
      <path d={path} {...markersOf(line.kind)} />
      {label !== undefined && (
        <>
          <rect x={label.x} y={label.y} width={label.width} height={label.height} />
          {label.texts.map((text, at) => (
            <text key={at} x={label.x + label.width / 2} y={label.y + 2 + LABEL_HEIGHT * (at + 0.5)}>
              {text}
            </text>
          ))}
        </>
      )}
    </g>
  );
  if (line.item === undefined) return drawn;
  return <a href={href("model", { in: links.place, item: line.item })}>{drawn}</a>;
}

/** The diagram of one level where it lies in the picture. Not drawn anew at each move of the picture, as its props stay the same. */
export const SheetView = memo(function SheetView({ sheet, place, item, isAround, onGrab }: Props) {
  const links = { place, item };
  const [focus, setFocus] = useState<Focus>({});
  const { boxes, lines } = sheet.placed;
  const { x, y } = originOf(sheet);
  const isFocused = onGrab === undefined && (focus.box !== undefined || focus.line !== undefined);
  const near = lines.filter(({ line }) => touches(focus, line)).map(({ line }) => line);
  const isNear = (box: string) => box === focus.box || near.some(({ from, to }) => box === from || box === to);
  const boxView = (placed: PlacedBox) => (
    <g
      key={placed.box.id}
      className={isFocused && !isFrameLike(placed.box) && !isNear(placed.box.id) ? "is-far" : undefined}
    >
      <BoxView placed={placed} links={links} onFocus={(box) => setFocus({ box })} />
    </g>
  );
  return (
    <g className={`classes-sheet ${isAround ? "is-around" : ""}`} onClick={() => setFocus({})}>
      {sheet.id !== undefined && (
        <rect className="classes-paper" {...sheet.around} {...showsDetails(`elements.${sheet.id}`, links)} />
      )}
      <g
        transform={`translate(${x} ${y}) scale(${sheet.scale})`}
        onPointerDown={onGrab && ((event) => onGrab(sheet.id, event))}
      >
        {boxes.filter(({ box }) => isFrameLike(box)).map(boxView)}
        {lines.map((placed) => (
          <g key={placed.line.id} className={isFocused && !near.includes(placed.line) ? "is-far" : undefined}>
            <LineView placed={placed} links={links} onFocus={(line) => setFocus({ line })} />
          </g>
        ))}
        {boxes.filter(({ box }) => !isFrameLike(box)).map(boxView)}
        {onGrab !== undefined && <Grips {...sheet.placed} />}
      </g>
    </g>
  );
});
