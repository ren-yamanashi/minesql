import { cellsOf } from "./cells";
import "./nodes.css";

export type NodeText = { cells: string; label?: string };

const CELL = 28;

export function Arrow({ label }: { label: string }) {
  return <span className="nodes-arrow" role="img" aria-label={label} />;
}

/** Nodes side by side, or from the root down when stacked. */
export function Nodes({ nodes, isStacked = false }: { nodes: NodeText[]; isStacked?: boolean }) {
  return (
    <div className={isStacked ? "nodes is-stacked" : "nodes"}>
      {nodes.map(({ cells, label }, at) => (
        <div key={at}>
          <div className="nodes-cells">
            {cellsOf(cells).map(({ text, size, kind }, index) => (
              <span key={index} className={`is-${kind}`} style={{ width: size * CELL }}>
                {text}
              </span>
            ))}
          </div>
          {label !== undefined && <small>{label}</small>}
        </div>
      ))}
    </div>
  );
}

/** The record that has not found its place yet. */
export function Incoming({ text, size = 1 }: { text: string; size?: number }) {
  return (
    <span className="nodes-incoming" style={{ width: size * CELL }}>
      {text}
    </span>
  );
}
