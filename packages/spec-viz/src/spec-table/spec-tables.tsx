import { useState } from "react";
import texts from "virtual:ui-texts";
import { keptRows, type PageSpecTables, wordsOf } from "../../site/spec-tables.ts";
import { fill } from "../../site/ui-texts.ts";
import { InlineText, phrasing } from "../relation/spec-markdown.tsx";
import { Figure } from "../ui/figure.tsx";
import { SearchField } from "../ui/search-field.tsx";
import { Heading, Section } from "../ui/section.tsx";

const words = texts.tables;

/**
 * Tables of the specification as written, each under the heading of its section, with a box above them: the words typed
 * in it keep the rows that hold them all, and a table left with none is not drawn.
 */
export function SpecTables({ drawing }: { drawing: PageSpecTables }) {
  const [query, setQuery] = useState("");
  const looked = wordsOf(query);
  const kept = drawing.tables.map((table) => keptRows(table, looked));
  const total = drawing.tables.reduce((sum, table) => sum + table.rows.length, 0);
  const count = kept.reduce((sum, rows) => sum + rows.length, 0);
  const status = looked.length === 0 ? "" : count === 0 ? words.none : fill(words.kept, { kept: count, total });
  return (
    <Section className="flow spec-tables" heading={drawing.title} headingClassName="flow-title">
      <SearchField label={words.filter} value={query} onChange={setQuery} status={status} />
      {drawing.tables.map((table, index) => {
        const rows = kept[index] ?? [];
        if (rows.length === 0) return null;
        return (
          <div key={table.id} className="spec-tables-part">
            <Heading className="spec-tables-heading">
              <InlineText text={table.heading} />
            </Heading>
            <Figure className="spec-table" name={table.heading.replaceAll("`", "")}>
              <table>
                <thead>
                  <tr>
                    {table.header.map((cell, column) => (
                      <th key={column}>{phrasing(cell)}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {rows.map((row) => (
                    <tr key={row}>
                      {table.rows[row]?.cells.map((cell, column) => (
                        <td key={column}>{phrasing(cell)}</td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </Figure>
          </div>
        );
      })}
    </Section>
  );
}
