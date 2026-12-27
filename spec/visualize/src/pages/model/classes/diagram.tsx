import { use, useState } from "react";
import { href } from "../../../route/route";
import { classModel, graphOf, type Line } from "./graph";
import { HEAD_HEIGHT, LABEL_HEIGHT, place, type PlacedBox, type PlacedLine, ROW_HEIGHT, TEXT_LEFT } from "./layout";
import { Legend, Markers, markersOf } from "./notation";
import "./diagram.css";

const MARGIN = 16;

// Made once, since a promise made while rendering would be a new one at each render
const placing = place(graphOf(classModel));

type Focus = { box?: string; line?: string };

const touches = ({ box, line }: Focus, one: Line): boolean =>
  line === one.id || (box !== undefined && [one.from, one.to].includes(box));

function BoxView({ placed, onFocus }: { placed: PlacedBox; onFocus: (box?: string) => void }) {
  const { box, x, y, width, height } = placed;
  const isFrame = box.look === "frame";
  return (
    <a
      className={`classes-box is-${box.look}`}
      href={href("model", { item: box.item })}
      onPointerEnter={() => onFocus(box.id)}
      onPointerLeave={() => onFocus()}
    >
      {box.hint !== undefined && <title>{box.hint}</title>}
      <rect x={x} y={y} width={width} height={height} rx="4" />
      {!isFrame && <rect className="classes-head" x={x} y={y} width={width} height={HEAD_HEIGHT} rx="4" />}
      <text
        className={`classes-name ${isFrame ? "" : "is-middle"}`}
        x={isFrame ? x + 14 : x + width / 2}
        y={y + HEAD_HEIGHT / 2}
      >
        {box.name}
      </text>
      {box.rows.map(({ text, hint }, at) => (
        <text key={text} x={x + TEXT_LEFT} y={y + HEAD_HEIGHT + 4 + ROW_HEIGHT * (at + 0.5)}>
          {hint !== undefined && <title>{hint}</title>}
          {text}
        </text>
      ))}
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

/** The elements of the model as a UML class diagram. */
export function ClassDiagram() {
  const { width, height, boxes, lines } = use(placing);
  const [focus, setFocus] = useState<Focus>({});
  const [isWhole, setIsWhole] = useState(true);
  const isFocused = focus.box !== undefined || focus.line !== undefined;
  const near = lines.filter(({ line }) => touches(focus, line)).map(({ line }) => line);
  const isNear = (box: string) => box === focus.box || near.some(({ from, to }) => box === from || box === to);
  const [frames, others] = [true, false].map((want) => boxes.filter(({ box }) => (box.look === "frame") === want));
  const viewBox = [-MARGIN, -MARGIN, width + 2 * MARGIN, height + 2 * MARGIN];

  const boxView = (placed: PlacedBox) => (
    <g key={placed.box.id} className={isFocused && !isNear(placed.box.id) ? "is-far" : undefined}>
      <BoxView placed={placed} onFocus={(box) => setFocus({ box })} />
    </g>
  );
  return (
    <section className="classes">
      <header>
        <h2>構成要素のクラス図</h2>
        <Legend />
        <button type="button" onClick={() => setIsWhole(!isWhole)}>
          {isWhole ? "実寸で見る" : "全体を見る"}
        </button>
      </header>
      <div className="classes-scroll">
        <svg
          className={isWhole ? "is-whole" : undefined}
          viewBox={viewBox.join(" ")}
          width={viewBox[2]}
          height={viewBox[3]}
          role="img"
          aria-label="構成要素のクラス図"
        >
          <Markers />
          {frames.map(boxView)}
          {lines.map((placed) => (
            <g key={placed.line.id} className={isFocused && !near.includes(placed.line) ? "is-far" : undefined}>
              <LineView placed={placed} onFocus={(line) => setFocus({ line })} />
            </g>
          ))}
          {others.map(boxView)}
        </svg>
      </div>
    </section>
  );
}
