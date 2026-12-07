import type { CSSProperties, ReactNode } from "react";
import type { CompareCell, PageCompare } from "../../site/compare.ts";
import type { PageNote } from "../../site/flows.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { usePageDiagram } from "./page-diagrams.tsx";

interface CompareProps {
  compare: PageCompare;
  /** The page's drawings a cell may hold, by their ids. */
  drawings: Map<string, ReactNode>;
}

const sides = ["left", "right"] as const;

/**
 * A section's items in two columns side by side, a row at a time so that the cells of a row start at the same height;
 * one column when only one side has items. Each side of a row starts with its column's title, so that the columns
 * still read apart when the narrow screen lays them one above the other.
 */
export function Compare({ compare, drawings }: CompareProps) {
  const shown = sides.filter((side) => compare.rows.some((row) => row[side].length > 0));
  const style = shown.length === 1 ? ({ "--beside-columns": "minmax(0, 1fr)" } as CSSProperties) : undefined;
  return (
    <div className="compare beside" style={style}>
      {compare.rows.flatMap((row, index) =>
        shown.map((side) => (
          <div className="compare-cell" key={`${index} ${side}`}>
            {row[side].map((cell, at) => (
              <Cell
                key={at}
                cell={cell}
                title={at === 0 ? compare.columns[side === "left" ? 0 : 1] : undefined}
                drawings={drawings}
              />
            ))}
          </div>
        )),
      )}
    </div>
  );
}

function Cell({
  cell,
  title,
  drawings,
}: {
  cell: CompareCell;
  title: string | undefined;
  drawings: Map<string, ReactNode>;
}) {
  return (
    <>
      {title && (
        <h4 className="compare-title">
          {title}
          {cell.kind === "items" && cell.subtitle && <span className="compare-subtitle">{cell.subtitle}</span>}
        </h4>
      )}
      {cell.kind === "items" && <Items items={cell.items} className="compare-items" />}
      {cell.kind === "drawing" && <Drawing id={cell.id} drawings={drawings} />}
      {cell.kind === "table" && (
        <div className="compare-table-scroll spec-table">
          <table className="compare-table">
            <thead>
              <tr>
                {cell.header.map((head, index) => (
                  <th key={index}>
                    <InlineText text={head} />
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {cell.rows.map((row, index) => (
                <tr key={index}>
                  {row.map((text, at) => (
                    <td key={at}>
                      <InlineText text={text} />
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

/** A drawing of the page's flows, or else one of its further diagrams and class diagrams. */
function Drawing({ id, drawings }: { id: string; drawings: Map<string, ReactNode> }) {
  const diagram = usePageDiagram(id);
  return <div className="compare-drawing">{drawings.get(id) ?? diagram}</div>;
}

function Items({ items, className }: { items: PageNote[]; className?: string }) {
  return (
    <ul className={className}>
      {items.map((item) => (
        <li key={item.text}>
          <InlineText text={item.text} />
          {item.children.length > 0 && <Items items={item.children} />}
        </li>
      ))}
    </ul>
  );
}
