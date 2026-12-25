import { offsetText, type Band } from "./band";
import { CellView } from "./cell-view";
import type { Span } from "./geometry";

type Props = { layout: string; band: Band; spans: Span[]; selected?: string };

/** The fields on one line, with the offset at which each one starts. */
export function BandLine({ layout, band, spans, selected }: Props) {
  const width = spans.reduce((sum, span) => sum + span.width, 0);
  const last = band.cells.at(-1);
  const end = last?.start === undefined || last.bits === undefined ? undefined : last.start + last.bits;
  return (
    <div style={{ width }}>
      <div className="layouts-axis">
        {band.cells.map((cell, index) => (
          <span key={cell.name} style={{ left: spans[index].left }}>
            {cell.start !== undefined && offsetText(cell.start)}
          </span>
        ))}
        {end !== undefined && <span style={{ right: 0 }}>{offsetText(end)}</span>}
      </div>
      <div className="layouts-cells">
        {band.cells.map((cell, index) => (
          <CellView
            key={cell.name}
            layout={layout}
            cell={cell}
            style={{ width: spans[index].width }}
            selected={cell.name === selected}
          />
        ))}
      </div>
    </div>
  );
}
