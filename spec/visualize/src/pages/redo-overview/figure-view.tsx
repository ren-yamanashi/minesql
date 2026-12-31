import { memo } from "react";
import type { Size } from "../../map/view";
import { useRoute } from "../../route/route";
import { Arrowhead, ARROW } from "../buffer-overview/arrowhead";
import { Hint } from "../overview/hint";
import type { Figure, FigureBox } from "./figure";
import { placeHref } from "./figure-levels";

const NAME = 24;
const LINE = 20;

function BoxView({ box, hint, href }: { box: FigureBox; hint: string; href?: string }) {
  const { x, y, width, height, name, lines = [], kind = "part" } = box;
  const isArea = kind === "area";
  const top = isArea ? y + 6 : y + (height - (name === undefined ? 0 : NAME) - lines.length * LINE) / 2;
  const firstLine = top + (name === undefined ? 0 : NAME) + LINE - 6;
  const rect = <rect className={`redo-box is-${kind}`} x={x} y={y} width={width} height={height} rx="5" />;
  return (
    <g className={box.isSkipped ? "is-skipped" : undefined}>
      {href === undefined ? (
        rect
      ) : (
        <a className="redo-open" href={href} aria-label={`${name}の中`}>
          {rect}
        </a>
      )}
      {name !== undefined && (
        <foreignObject className="redo-name" x={x} y={top} width={width} height={NAME}>
          <div className={isArea ? "is-start" : kind === "label" ? "is-label" : undefined}>
            {name}
            <Hint name={name} text={hint} />
          </div>
        </foreignObject>
      )}
      {lines.map((line, at) => (
        <text
          key={line}
          className={isArea ? undefined : "is-middle"}
          x={isArea ? x + 12 : x + width / 2}
          y={firstLine + at * LINE}
        >
          {line}
        </text>
      ))}
    </g>
  );
}

type Props = { figure: Figure; size: Size; place: readonly string[]; texts: Record<string, string> };

/** Draws a picture, with a link on every box that opens. */
export const FigureView = memo(function FigureView({ figure, size, place, texts }: Props) {
  const route = useRoute();
  return (
    <svg className="redo-figure" viewBox={`0 0 ${size.width} ${size.height}`} aria-label={figure.label}>
      <Arrowhead />
      {figure.boxes.map((box) => (
        <BoxView
          key={`${box.x}/${box.y}/${box.width}`}
          box={box}
          hint={texts[box.name ?? ""]}
          href={box.opens === undefined ? undefined : placeHref(route, [...place, box.opens])}
        />
      ))}
      {figure.lines.map(({ path, isPlain, isDashed, isSkipped }) => (
        <path
          key={path}
          className={`redo-line${isDashed ? " is-dashed" : ""}${isSkipped ? " is-skipped" : ""}`}
          d={path}
          markerEnd={isPlain ? undefined : ARROW}
        />
      ))}
      {figure.texts.map(({ x, y, text, anchor = "start", isStrong, isSkipped }) => (
        <text
          key={`${x}/${y}`}
          className={`is-${anchor}${isStrong ? " is-strong" : ""}${isSkipped ? " is-skipped" : ""}`}
          x={x}
          y={y}
        >
          {text}
        </text>
      ))}
    </svg>
  );
});
