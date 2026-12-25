import { Outcome } from "./figure";
import { Terms } from "./formula-figure";
import type { DecisionTable, Lookup } from "./model";

const cells = {
  yes: { text: "はい", className: "rules-cell-yes" },
  no: { text: "いいえ", className: "rules-cell-no" },
  any: { text: "−", className: "rules-cell-any" },
};

const hitPolicies = {
  first: "上の行から順に見て、最初に当てはまった行を採る",
  unique: "当てはまる行は 1 つに決まる",
};

export function DecisionFigure({ rule }: { rule: DecisionTable }) {
  const hasAny = rule.rows.some((row) => row.when.includes("any"));
  return (
    <div>
      {rule.on !== undefined && <p className="rules-figure-title">{rule.on}</p>}
      <p className="rules-hint">
        {hitPolicies[rule.hitPolicy]}
        {hasAny && "。− は、はいでもいいえでもよい"}
      </p>
      <table className="rules-table rules-decision">
        <thead>
          <tr>
            <th aria-label="行" />
            {rule.conditions.map((condition, index) => (
              <th key={condition}>
                <span className="rules-box-label">条件 {index + 1}</span>
                {condition}
              </th>
            ))}
            <th className="rules-cell-result">
              <span className="rules-box-label">結果</span>
            </th>
          </tr>
        </thead>
        <tbody>
          {rule.rows.map((row, index) => (
            <tr key={row.when.join()}>
              <th>{index + 1}</th>
              {row.when.map((answer, column) => (
                <td key={rule.conditions[column]} className={cells[answer].className}>
                  {cells[answer].text}
                </td>
              ))}
              <td className="rules-cell-result">
                <Outcome result={row.then} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {rule.terms !== undefined && <Terms terms={rule.terms} />}
    </div>
  );
}

const byteOrders = { big: "ビッグエンディアン", little: "リトルエンディアン" };

export function LookupFigure({ rule }: { rule: Lookup }) {
  return (
    <div>
      <p className="rules-figure-title">
        {rule.name}
        {rule.on !== undefined && <span className="rules-figure-on">場面: {rule.on}</span>}
      </p>
      <table className="rules-table">
        <thead>
          <tr>
            {rule.keys.map((key) => (
              <th key={key} className="rules-cell-key">
                {key}
              </th>
            ))}
            {rule.values.map((value) => (
              <th key={value}>{value}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rule.rows.map((row) => (
            <tr key={row.key.join()}>
              {row.key.map((key, index) => (
                <th key={rule.keys[index]} className="rules-cell-key">
                  {key}
                </th>
              ))}
              {row.value.map((value, index) => (
                <td key={rule.values[index]}>
                  {value}
                  {index === 0 && row.byteOrder !== undefined && (
                    <span className="rules-cell-note">バイトの並び: {byteOrders[row.byteOrder]}</span>
                  )}
                  {index === 0 &&
                    row.notes?.map((note) => (
                      <span key={note} className="rules-cell-note">
                        {note}
                      </span>
                    ))}
                </td>
              ))}
            </tr>
          ))}
          {rule.otherwise !== undefined && (
            <tr>
              <th className="rules-cell-key" colSpan={rule.keys.length}>
                上のどれでもない
              </th>
              <td colSpan={rule.values.length}>{rule.otherwise}</td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}
