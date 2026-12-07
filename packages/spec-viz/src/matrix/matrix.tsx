import texts from "virtual:ui-texts";
import type { MatrixRow, PageMatrix } from "../../site/model-tables.ts";
import { fill } from "../../site/ui-texts.ts";
import { inlineHtml } from "../layout/field-html.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { Decor, HiddenText } from "../ui/decor.tsx";
import { hintTrigger } from "../ui/hint.ts";

/**
 * A table of models/ as a matrix: each cell tells whether its row and its column go together by a sign as well as by
 * its color, and a row marked ※ shows the specification's item about it on hover and focus.
 */
export function Matrix({ matrix }: { matrix: PageMatrix }) {
  const marked = matrix.rows.some((row) => row.mark);
  return (
    <figure className="matrix">
      <figcaption className="matrix-title">{matrix.title}</figcaption>
      {marked && <p className="matrix-hint">{texts.matrix.hint}</p>}
      <div className="matrix-scroll spec-table">
        <table className="matrix-table">
          <thead>
            <tr>
              {matrix.heads.map((head) => (
                <th key={head} rowSpan={2} className="matrix-head">
                  <InlineText text={head} />
                </th>
              ))}
              {matrix.groups.map((group) => (
                <th key={group.name} colSpan={group.columns.length} className="matrix-group">
                  {group.name}
                </th>
              ))}
            </tr>
            <tr>
              {matrix.groups.flatMap((group) =>
                group.columns.map((column) => (
                  <th key={column} className="matrix-column">
                    <InlineText text={column} />
                  </th>
                )),
              )}
            </tr>
          </thead>
          <tbody>
            {matrix.rows.map((row) => (
              <Row key={row.heads.join(" ")} matrix={matrix} row={row} />
            ))}
          </tbody>
        </table>
      </div>
    </figure>
  );
}

function Row({ matrix, row }: { matrix: PageMatrix; row: MatrixRow }) {
  const [name = "", ...rest] = row.heads;
  return (
    <tr>
      <th className="matrix-row">
        <InlineText text={name} />
        {row.mark && <Mark id={`${matrix.id} ${name}`} row={name} items={row.mark} />}
      </th>
      {rest.map((head, index) => (
        <td key={index} className="matrix-cell">
          <InlineText text={head} />
        </td>
      ))}
      {row.values.map((value, index) => (
        <td key={index} className={`matrix-cell matrix-${value.kind}`}>
          <Decor className="matrix-sign">{value.kind === "yes" ? "✓" : "✕"}</Decor>
          {value.text}
        </td>
      ))}
    </tr>
  );
}

/** The item of the specification about a row, shown on hover and focus of the ※ beside the row's name. */
function Mark({ id, row, items }: { id: string; row: string; items: string[] }) {
  const [item = "", ...nested] = items;
  const list = nested.length > 0 ? `<ul>${nested.map((text) => `<li>${inlineHtml(text)}</li>`).join("")}</ul>` : "";
  const title = fill(texts.matrix.mark, { row: row.replaceAll("`", "") });
  const hint = hintTrigger({ id, title, html: `<p>${inlineHtml(item)}</p>${list}` });
  return (
    <span className="matrix-mark" {...hint.props}>
      <Decor>※</Decor>
      <HiddenText>{`${title}: ${items.join(" ").replaceAll("`", "")}`}</HiddenText>
    </span>
  );
}
