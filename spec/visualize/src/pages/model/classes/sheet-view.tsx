import { memo, useState } from "react";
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
import { markersOf } from "./notation";
import { originOf, type Sheet } from "./sheets";

type Focus = { box?: string; line?: string };

const touches = ({ box, line }: Focus, one: Line): boolean =>
  line === one.id || (box !== undefined && [one.from, one.to].includes(box));

function BoxView({ placed, onFocus }: { placed: PlacedBox; onFocus: (box?: string) => void }) {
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
      {box.rows.map(({ text, hint }, at) => (
        <text key={text} x={x + TEXT_LEFT} y={rowAt(at)}>
          {hint !== undefined && <title>{hint}</title>}
          {text}
        </text>
      ))}
      {box.inside.length > 0 && (
        <text className="classes-open" x={x + TEXT_LEFT} y={rowAt(box.rows.length)}>
          ＋ 中を見る
        </text>
      )}
      {box.inside.map((name, at) => (
        <text key={name} className="classes-inside" x={x + 2 * TEXT_LEFT} y={rowAt(box.rows.length + 1 + at)}>
          {name}
        </text>
      ))}
    </>
  );
  const className = `classes-box is-${box.look}`;
  if (box.item === undefined) return <g className={className}>{drawn}</g>;
  return (
    <a
      className={className}
      href={href("model", box.inside.length > 0 ? { in: box.id } : { item: box.item })}
      onPointerEnter={() => onFocus(isFrame ? undefined : box.id)}
      onPointerLeave={() => onFocus()}
    >
      {drawn}
    </a>
  );
}

function LineView({ placed, onFocus }: { placed: PlacedLine; onFocus: (line?: string) => void }) {
  const { line, points, label } = placed;
  const path = points.map(({ x, y }, at) => `${at === 0 ? "M" : "L"} ${x} ${y}`).join(" ");
  const drawn = (
    <g
      className={`classes-line is-${line.kind}`}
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
  return line.item === undefined ? drawn : <a href={href("model", { item: line.item })}>{drawn}</a>;
}

/** The diagram of one level where it lies in the picture. Not drawn anew at each move of the picture, as its props stay the same. */
export const SheetView = memo(function SheetView({ sheet, isAround }: { sheet: Sheet; isAround: boolean }) {
  const [focus, setFocus] = useState<Focus>({});
  const { boxes, lines } = sheet.placed;
  const { x, y } = originOf(sheet);
  const isFocused = focus.box !== undefined || focus.line !== undefined;
  const near = lines.filter(({ line }) => touches(focus, line)).map(({ line }) => line);
  const isNear = (box: string) => box === focus.box || near.some(({ from, to }) => box === from || box === to);
  const boxView = (placed: PlacedBox) => (
    <g
      key={placed.box.id}
      className={isFocused && !isFrameLike(placed.box) && !isNear(placed.box.id) ? "is-far" : undefined}
    >
      <BoxView placed={placed} onFocus={(box) => setFocus({ box })} />
    </g>
  );
  return (
    <g className={`classes-sheet ${isAround ? "is-around" : ""}`} onClick={() => setFocus({})}>
      {sheet.id !== undefined && <rect className="classes-paper" {...sheet.around} />}
      <g transform={`translate(${x} ${y}) scale(${sheet.scale})`}>
        {boxes.filter(({ box }) => isFrameLike(box)).map(boxView)}
        {lines.map((placed) => (
          <g key={placed.line.id} className={isFocused && !near.includes(placed.line) ? "is-far" : undefined}>
            <LineView placed={placed} onFocus={(line) => setFocus({ line })} />
          </g>
        ))}
        {boxes.filter(({ box }) => !isFrameLike(box)).map(boxView)}
      </g>
    </g>
  );
});
