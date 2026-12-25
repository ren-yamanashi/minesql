import { href } from "../../route/route";
import { forms } from "./forms";
import { elements, rules } from "./model";
import { countOf } from "./scope";

const most = Math.max(...elements.flatMap(({ id }) => forms.map(({ form }) => countOf(id, form))));

/** Tints a cell by its count, up to a strength that keeps the text readable. */
const tint = (count: number): string =>
  `color-mix(in srgb, var(--inside) ${Math.round((count / most) * 45)}%, var(--surface))`;

export function Overview() {
  return (
    <section className="rules-overview">
      <h2>構成要素と規則の形ごとの件数 (全 {rules.length} 件)</h2>
      <p className="rules-hint">
        行は規則が付く構成要素
        (字下げは、上の構成要素の部分)、列は規則の形。数を押すと、その規則を開く。色が濃いほど件数が多い
      </p>
      <table className="rules-matrix">
        <thead>
          <tr>
            <th>構成要素</th>
            {forms.map(({ form, name, question, mark }) => (
              <th key={form}>
                <a href={href("rules", { form })}>
                  <span className="rules-mark">{mark}</span>
                  {name}
                </a>
                <span className="rules-matrix-question">{question}</span>
              </th>
            ))}
            <th>計</th>
          </tr>
        </thead>
        <tbody>
          {elements.map(({ id, name, depth }) => (
            <tr key={id}>
              <th style={{ paddingLeft: 12 + depth * 18 }}>
                <a href={href("rules", { element: id })}>{name}</a>
              </th>
              {forms.map(({ form }) => {
                const count = countOf(id, form);
                return (
                  <td key={form} style={{ background: tint(count) }}>
                    {count > 0 && <a href={href("rules", { element: id, form })}>{count}</a>}
                  </td>
                );
              })}
              <td className="rules-matrix-sum">{countOf(id)}</td>
            </tr>
          ))}
          <tr className="rules-matrix-sum">
            <th>計</th>
            {forms.map(({ form }) => (
              <td key={form}>{countOf(undefined, form)}</td>
            ))}
            <td>{rules.length}</td>
          </tr>
        </tbody>
      </table>
    </section>
  );
}
