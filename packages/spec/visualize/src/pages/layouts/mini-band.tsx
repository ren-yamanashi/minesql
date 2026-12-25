import { bandOf } from "./band";
import { scaledSpans, type Span } from "./geometry";
import { layoutModel } from "./layout-model";

const MIN_CELL = 100;
// Below this width a name of a few characters breaks at every second one, and reads better from top to bottom
const HORIZONTAL_FROM = 76;

export const miniSpans = (id: string, width: number): Span[] =>
  scaledSpans(bandOf(layoutModel.layouts[id]).cells, width, MIN_CELL);

export const hasVerticalNames = (id: string, width: number): boolean =>
  miniSpans(id, width).some((span) => span.width < HORIZONTAL_FROM);

/** The band of a layout with the names of the fields only, for the pictures that show several layouts. */
export function MiniBand({ id, width, height }: { id: string; width: number; height: number }) {
  const spans = miniSpans(id, width);
  return (
    <div className="layouts-mini" style={{ width, height }}>
      {bandOf(layoutModel.layouts[id]).cells.map((cell, index) => (
        <span
          key={cell.name}
          className={`layouts-kind-${cell.kind} ${spans[index].width < HORIZONTAL_FROM ? "is-vertical" : ""}`}
          style={{ width: spans[index].width }}
          title={`${cell.name}: ${cell.size}`}
        >
          <b>{cell.name}</b>
        </span>
      ))}
    </div>
  );
}
