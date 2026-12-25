import { flowHref } from "../../../item/item-href";
import { matrixOf, type MatrixCell } from "../moves";
import { model } from "../types";
import { FlowCard } from "./flow-card";

const matrix = matrixOf(model);

function Cell({ flow, via }: MatrixCell) {
  if (via === "own") return <FlowCard flow={flow} />;
  return (
    <a className={`flows-chip flows-chip-${via}`} href={flowHref(flow)}>
      <span className="flows-chip-kind">{via === "detail" ? "詳しく" : "使う"}</span>
      <span className="flows-chip-name">{model.flows[flow].name}</span>
      <span aria-hidden>→</span>
    </a>
  );
}

export function FlowMatrix() {
  return (
    <table className="flows-matrix">
      <thead>
        <tr>
          <th scope="col">振る舞い ＼ 焦点</th>
          {matrix.focuses.map((focus) => (
            <th key={focus} scope="col">
              {model.elements[focus].name}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {matrix.rows.map(({ responsibility, label, cells }) => (
          <tr key={responsibility}>
            <th scope="row">{label}</th>
            {matrix.focuses.map((focus) => (
              <td key={focus}>
                {(cells[focus] ?? []).map((cell) => (
                  <Cell key={`${cell.via}-${cell.flow}`} {...cell} />
                ))}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export function MatrixLegend() {
  return (
    <div className="flows-legend" aria-label="凡例">
      <span className="flows-legend-entry">
        <span className="flows-legend-box flows-legend-card" />
        その振る舞いの流れ
      </span>
      <span className="flows-legend-entry">
        <span className="flows-chip-kind flows-legend-detail">詳しく</span>
        同じ行の流れの段を、細かく書いた流れ
      </span>
      <span className="flows-legend-entry">
        <span className="flows-chip-kind flows-legend-uses">使う</span>
        同じ行の流れの段が行う別の流れ
      </span>
    </div>
  );
}
