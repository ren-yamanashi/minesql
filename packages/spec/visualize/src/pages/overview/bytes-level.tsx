import { useRoute } from "../../route/route";
import { offsetText, onBytes } from "../layouts/band";
import type { TreeNode } from "../operate/tree";
import type { ByteCell, Bytes } from "./bytes";
import { CELLS_TOP, piecesOf } from "./bytes-figure";
import { Hint } from "./hint";
import { nodeHref, type Step } from "./place";

/** More units than this in one cell would leave no room between their borders. */
const MOST_UNITS = 16;

const ORIGIN = "レコードの位置として使う場所。ほかのレコードやスロットは、ここを指す";

type Props = { node: TreeNode; steps: readonly Step[]; bytes: Bytes };

export function BytesLevel({ node, steps, bytes }: Props) {
  const route = useRoute();
  const { cells, axis, origin } = bytes;
  const unit = cells.every(onBytes) ? 8 : 1;
  const hrefOf = ({ opens }: ByteCell): string | undefined =>
    opens === undefined ? undefined : nodeHref(route, node.id, [...steps, opens]);
  const legend = [
    `箱 1 つ = 1 ${unit === 8 ? "バイト" : "ビット"}`,
    ...(cells.some(({ bits }) => bits === undefined) ? ["斜線 = 長さが決まっていない"] : []),
  ];
  return (
    <>
      <p className="overview-axis" style={{ top: CELLS_TOP - 24 }}>
        <span>{axis}</span>
        <span>{legend.join("、")}</span>
      </p>
      {piecesOf(cells).map(({ cell, box, bits, isFirst }) => {
        const href = hrefOf(cell);
        const units = bits === undefined ? 0 : bits / unit;
        const isOrigin = origin !== undefined && cells.indexOf(cell) === origin;
        return (
          <div
            key={`${cell.name} ${box.y}`}
            className={`overview-cell${href === undefined ? "" : " is-open"}${isOrigin ? " is-origin" : ""}`}
            style={{ left: box.x, top: box.y - 22, width: box.width }}
          >
            <span className="overview-offset">
              {isOrigin ? (
                <>
                  起点 <Hint name="起点" text={ORIGIN} />
                </>
              ) : (
                isFirst && cell.start !== undefined && offsetText(cell.start)
              )}
            </span>
            <a
              href={href}
              className={`overview-units${bits === undefined ? " is-variable" : ""}`}
              style={{ height: box.height }}
            >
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
    </>
  );
}
