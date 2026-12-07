import type { CSSProperties } from "react";
import texts from "virtual:ui-texts";
import type { BandItem, BracketPiece, CellPiece, LinkLane } from "../../site/band-layout.ts";
import type { PageBand } from "../../site/bands.ts";
import { fill } from "../../site/ui-texts.ts";
import { fieldHtml } from "../layout/field-html.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { Decor } from "../ui/decor.tsx";
import { hintTrigger } from "../ui/hint.ts";

/** The kinds of cells take the colors of the band's kinds in turn (styles/colors.css). */
const kindColors = 6;

/** The class that colors a cell of the kind at `index` among the band's kinds. */
export const kindClass = (index: number) => `band-kind-${(index % kindColors) + 1}`;

/** Where an item goes on the grid: its row, and its columns (a point takes the column after it, or the last one). */
function area(item: BandItem, columns: number): CSSProperties {
  const [from, to] = item.span;
  const point = from === to;
  const start = point && from === columns ? from - 1 : from;
  return { gridRow: item.row + 1, gridColumn: `${start + 1} / ${point ? start + 2 : to + 1}` };
}

/** An item of the grid of bands. */
export function BandItemView({ item, band, columns }: { item: BandItem; band: PageBand; columns: number }) {
  const style = area(item, columns);
  switch (item.type) {
    case "cell":
      return <Cell piece={item} band={band} style={style} />;
    case "bracket":
      return <Bracket piece={item} style={style} />;
    case "links":
      return <Links lane={item} style={style} />;
    case "edge":
      return (
        <span className={item.end ? "band-edge band-edge-end" : "band-edge"} style={style}>
          {item.text}
        </span>
      );
    case "name":
      return (
        <span className="band-name" style={style}>
          <InlineText text={item.text} />
        </span>
      );
    case "result":
      return (
        <span className="band-row-result" style={style}>
          <span className="band-result-label">{texts.bands.result}</span> <InlineText text={item.text} />
        </span>
      );
    case "gap":
      return <span className="band-gap" style={style} />;
  }
}

function Cell({ piece, band, style }: { piece: CellPiece; band: PageBand; style: CSSProperties }) {
  const { cell } = piece;
  const kind = cell.kind === undefined ? undefined : band.kinds[cell.kind];
  const className = [
    "band-cell",
    ...(cell.kind === undefined ? [piece.ref.cell % 2 === 1 ? "band-shaded" : "band-plain"] : [kindClass(cell.kind)]),
    ...(cell.size === undefined ? ["band-text-size"] : []),
    ...(cell.pale ? ["band-pale"] : []),
    ...(cell.dashed ? ["band-dashed"] : []),
    ...(piece.lit ? ["band-lit"] : []),
    ...(piece.shrunk ? ["band-shrunk"] : []),
    ...(piece.continues ? ["band-continues"] : []),
    ...(piece.continued ? ["band-continued"] : []),
  ].join(" ");
  // A cell of things or of a fraction holds one value; any other cell holds one under each of its units.
  const units = band.unit !== "item" && band.unit !== "fraction";
  const field = {
    ...(cell.offset === undefined ? {} : { offset: cell.offset }),
    ...(band.unit === "item" ? {} : { size: cell.sizeText }),
    meaning: cell.text ?? "",
  };
  const hint = cell.text
    ? hintTrigger(
        {
          id: `${band.id} ${piece.ref.row} ${piece.ref.cell} ${piece.span[0]}`,
          title: cell.name.replaceAll("`", ""),
          html: fieldHtml(field, texts.layouts),
        },
        piece.first,
      ).props
    : {};
  const size =
    band.unit === "item"
      ? undefined
      : piece.shrunk
        ? fill(texts.layouts.shrunk, { size: cell.sizeText })
        : cell.sizeText;
  return (
    <div className={className} style={style} {...hint}>
      <span className="band-cell-head">
        {piece.continued ? (
          <span className="band-offset">{texts.layouts.continued}</span>
        ) : (
          cell.offset !== undefined && <span className="band-offset">{cell.offset}</span>
        )}
        <span className="band-cell-name">
          {piece.lit && <Decor className="band-lit-mark">● </Decor>}
          {kind?.mark !== undefined ? <span className="band-mark">{kind.mark}</span> : <InlineText text={cell.name} />}
        </span>
        {kind && kind.mark === undefined && piece.first && (
          <span className="band-kind-name">
            <InlineText text={kind.name} />
          </span>
        )}
        {size !== undefined && piece.first && <span className="band-size">{size}</span>}
        {cell.repeat && <Decor className="band-repeat">↻</Decor>}
      </span>
      {piece.values.length > 0 &&
        (units ? (
          <span className="band-values" style={{ "--values": piece.values.length } as CSSProperties}>
            {piece.values.map((value, index) => (
              <span key={index} className="band-value">
                {value}
              </span>
            ))}
          </span>
        ) : (
          <span className="band-value band-value-whole">
            <InlineText text={piece.values[0] ?? ""} />
          </span>
        ))}
    </div>
  );
}

function Bracket({ piece, style }: { piece: BracketPiece; style: CSSProperties }) {
  const { side, style: kind, label } = piece.bracket;
  const shape = kind === "label" ? "band-bracket-label-only" : `band-bracket-${kind}`;
  const className = `band-bracket band-bracket-${side} ${shape}`;
  return (
    <div className={className} style={style}>
      {piece.first && (
        <span className="band-bracket-label">
          <InlineText text={label} />
        </span>
      )}
      {kind !== "label" && <Decor className="band-bracket-line" />}
    </div>
  );
}

/** Lines of a lane drawn with a scale of units across and the lane's height down; arcs as boxes open at the top. */
function Links({ lane, style }: { lane: LinkLane; style: CSSProperties }) {
  if (lane.arcs) {
    return (
      <div className="band-arcs" style={style}>
        {lane.lines.map(({ from, to }, index) => (
          <Decor
            key={index}
            className={from <= to ? "band-arc" : "band-arc band-arc-back"}
            style={{
              left: `${(Math.min(from, to) / lane.width) * 100}%`,
              width: `${(Math.abs(to - from) / lane.width) * 100}%`,
            }}
          />
        ))}
      </div>
    );
  }
  return (
    <Decor className="band-links" style={style}>
      <svg viewBox={`0 0 ${lane.width} 1`} preserveAspectRatio="none">
        {lane.lines.map(({ from, to }, index) => (
          <line key={index} x1={from} y1={0} x2={to} y2={1} vectorEffect="non-scaling-stroke" />
        ))}
      </svg>
    </Decor>
  );
}
