import { useRoute } from "../../route/route";
import { offsetText, onBytes } from "../layouts/band";
import { canFold, foldRows, rowBits, scaledSpans } from "../layouts/geometry";
import { useWidth } from "../layouts/use-width";
import type { TreeNode } from "../operate/tree";
import type { ByteCell, Bytes } from "./bytes";
import { Hint } from "./hint";
import { nodeHref, type Step } from "./place";

const MIN_CELL = 104;
const MIN_WHOLE = 60;
/** More units than this in one cell would leave no room between their borders. */
const MOST_UNITS = 16;

type Piece = { cell: ByteCell; width: number; bits?: number; isFirst: boolean };

/** The rows of the band: folded at a fixed number of bytes where all lengths are known, and one row otherwise. */
function rowsOf(cells: ByteCell[], width: number): Piece[][] {
  if (!canFold(cells)) {
    return [
      scaledSpans(cells, width, MIN_CELL).map((span, at) => ({
        cell: cells[at],
        width: span.width,
        bits: cells[at].bits,
        isFirst: true,
      })),
    ];
  }
  const perRow = rowBits(cells, width, MIN_CELL, MIN_WHOLE);
  return foldRows(cells, perRow).map(({ pieces }) =>
    pieces.map(({ cell, bits, first }) => ({ cell, width: (bits / perRow) * width, bits, isFirst: first })),
  );
}

type Props = { node: TreeNode; steps: Step[]; bytes: Bytes };

export function BytesLevel({ node, steps, bytes }: Props) {
  const route = useRoute();
  const [ref, width] = useWidth(760);
  const { cells, lead, origin } = bytes;
  const unit = cells.every(onBytes) ? 8 : 1;
  const hrefOf = ({ opens }: ByteCell): string | undefined =>
    opens === undefined ? undefined : nodeHref(route, node.id, [...steps, opens]);
  return (
    <>
      <p className="overview-lead">{lead}</p>
      <div ref={ref} className="overview-figure is-bytes">
        {rowsOf(cells, width).map((row, at) => (
          <div key={at} className="overview-row">
            {row.map(({ cell, width: cellWidth, bits, isFirst }) => {
              const href = hrefOf(cell);
              const units = bits === undefined ? 0 : bits / unit;
              const isOrigin = origin !== undefined && cells.indexOf(cell) === origin;
              return (
                <div
                  key={cell.name}
                  className={`overview-cell${href === undefined ? "" : " is-open"}${isOrigin ? " is-origin" : ""}`}
                  style={{ width: cellWidth }}
                >
                  <span className="overview-offset">
                    {isOrigin ? "起点" : isFirst && cell.start !== undefined ? offsetText(cell.start) : ""}
                  </span>
                  <a href={href} className={`overview-units${bits === undefined ? " is-variable" : ""}`}>
                    {units <= MOST_UNITS && Array.from({ length: units }, (_, one) => <i key={one} />)}
                  </a>
                  <span className="overview-cell-name">
                    <a href={href}>{isFirst ? cell.name : `${cell.name} (続き)`}</a>
                    {isFirst && cell.text !== undefined && <Hint name={cell.name} text={cell.text} />}
                  </span>
                  {isFirst && <span>{cell.size}</span>}
                </div>
              );
            })}
          </div>
        ))}
      </div>
      <p className="overview-note">
        {[
          `小さい箱 1 つが 1 ${unit === 8 ? "バイト" : "ビット"}`,
          ...(cells.some(({ bits }) => bits === undefined) ? ["斜線は、長さが決まっていない欄"] : []),
          ...(cells.some(({ opens }) => opens !== undefined) ? ["青い枠の欄を押すと、その中を見られる"] : []),
        ].join("。")}
      </p>
    </>
  );
}
