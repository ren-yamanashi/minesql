import { useRef, useState } from "react";
import texts from "virtual:ui-texts";
import { type PageChoiceTable, pickedRow } from "../../site/choices.ts";
import { fill } from "../../site/ui-texts.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { Button } from "../ui/button.tsx";
import { ChoiceGroup, focusFirstOption } from "../ui/choice-group.tsx";
import { HiddenText } from "../ui/decor.tsx";
import { Figure } from "../ui/figure.tsx";
import { Heading } from "../ui/section.tsx";

const words = texts.choices;

/** Markdown without its code spans' backticks, for a screen reader. */
const plain = (markdown: string) => markdown.replaceAll("`", "");

/**
 * A table of the specification the reader picks a row of: a value of each column of the choice picks the one row that
 * applies, whose other cells (the result) show above the table, and the row is marked in the whole table below.
 */
export function ChoiceTable({ table }: { table: PageChoiceTable }) {
  const [chosen, setChosen] = useState<(string | undefined)[]>(() => table.inputs.map(() => undefined));
  const inputsRef = useRef<HTMLDivElement>(null);
  const picked = pickedRow(table, chosen);
  const row = picked === undefined ? undefined : table.rows[picked];
  const inputs = table.inputs.map((input) => input.column);
  const results = table.header.flatMap((header, column) => (inputs.includes(column) ? [] : [{ header, column }]));
  const result = row ? results.map(({ column }) => plain(row.cells[column] ?? "")).join(", ") : "";
  return (
    <div className="flow choice">
      {table.title && <Heading className="flow-title">{table.title}</Heading>}
      {table.intro && (
        <p className="choice-intro">
          <InlineText text={table.intro} />
        </p>
      )}
      <p className="choice-guide">{words.guide}</p>
      <div className="choice-inputs" ref={inputsRef}>
        {table.inputs.map((input, index) => (
          <ChoiceGroup
            key={input.column}
            legend={<InlineText text={table.header[input.column] ?? ""} />}
            name={`${table.id} ${input.column}`}
            options={input.options.map((value) => ({ value, label: <InlineText text={value} /> }))}
            chosen={chosen[index]}
            onChoose={(value) => setChosen((values) => values.map((old, at) => (at === index ? value : old)))}
          />
        ))}
        <Button
          className="choice-clear"
          onClick={() => {
            setChosen(table.inputs.map(() => undefined));
            focusFirstOption(inputsRef.current);
          }}
          disabled={chosen.every((value) => value === undefined)}
        >
          {words.clear}
        </Button>
      </div>
      <p className="choice-result">
        {row &&
          results.map(({ header, column }) => (
            <span key={column} className="choice-result-cell">
              <span className="choice-result-header">
                <InlineText text={header} />
              </span>
              <InlineText text={row.cells[column] ?? ""} />
            </span>
          ))}
        <HiddenText live>{row && picked !== undefined ? fill(words.result, { n: picked + 1, result }) : ""}</HiddenText>
      </p>
      <Figure className="spec-table choice-table" name={table.title || words.table}>
        <table>
          <thead>
            <tr>
              {table.header.map((header, column) => (
                <th key={column}>
                  <InlineText text={header} />
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {table.rows.map((cells, index) => (
              <tr key={index} className={index === picked ? "choice-picked" : undefined}>
                {cells.cells.map((cell, column) => (
                  <td key={column}>
                    <InlineText text={cell} />
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </Figure>
    </div>
  );
}
