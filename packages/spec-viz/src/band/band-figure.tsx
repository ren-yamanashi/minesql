import { type CSSProperties, useState } from "react";
import texts from "virtual:ui-texts";
import { bandGrid } from "../../site/band-layout.ts";
import type { PageBand } from "../../site/bands.ts";
import type { PageNote } from "../../site/flows.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { ChoiceGroup } from "../ui/choice-group.tsx";
import { Figure } from "../ui/figure.tsx";
import { Section } from "../ui/section.tsx";
import { TextAlternative } from "../ui/text-alternative.tsx";
import { BandItemView, kindClass } from "./band-parts.tsx";
import { bandText } from "./band-text.ts";

const words = texts.bands;

/**
 * Bands of cells drawn from the text of the specification: the items of the specification it rests on above them,
 * the example the reader chooses (when there are more than one), the kinds of cells, then the bands on a grid whose
 * columns are units, so that a unit is as wide in each band. A cell that has a description shows it on hover and focus.
 */
export function BandFigure({ band }: { band: PageBand }) {
  const [example, setExample] = useState(0);
  const grid = bandGrid(band, example);
  const shown = band.examples[example];
  const described = [band.rows, ...band.examples.map((one) => one.rows ?? [])].some((rows) =>
    rows.some((row) => row.cells.some((cell) => cell.text)),
  );
  const style = {
    gridTemplateColumns: [
      // A unit grows past its share only when a cell's words do not fit in it.
      ...grid.columns.map((width) => `minmax(min-content, ${width}fr)`),
      ...(grid.results ? ["auto"] : []),
    ].join(" "),
    "--band-units": grid.columns.reduce((sum, width) => sum + width, 0),
  } as CSSProperties;
  return (
    <Section className="flow band-diagram" heading={band.title} headingClassName="flow-title">
      {described && <p className="band-hint">{words.hint}</p>}
      {band.above.length > 0 && <Notes notes={band.above} className="band-above" />}
      {band.examples.length > 1 && (
        <ChoiceGroup
          legend={words.example}
          name={`${band.id} example`}
          options={band.examples.map((one, index) => ({
            value: String(index),
            label: <InlineText text={one.name ?? ""} />,
          }))}
          chosen={String(example)}
          onChoose={(value) => setExample(Number(value))}
        />
      )}
      {band.kinds.some((kind) => kind.mark !== undefined) && (
        <div className="band-legend">
          <span className="band-legend-title">{words.legend}</span>
          <ul>
            {band.kinds.map((kind, index) => (
              <li key={kind.name} className={`band-cell ${kindClass(index)}`}>
                {kind.mark !== undefined && <span className="band-mark">{kind.mark}</span>}
                <InlineText text={kind.name} />
              </li>
            ))}
          </ul>
        </div>
      )}
      <Figure className="band-figure" name={band.title || words.diagram}>
        <TextAlternative groups={bandText(band, example, words)} />
        <div className={`band-grid band-grid-${band.unit}`} style={style}>
          {grid.items.map((item, index) => (
            <BandItemView key={index} item={item} band={band} columns={grid.columns.length} />
          ))}
        </div>
      </Figure>
      {shown?.result !== undefined && (
        <p className="band-result">
          <span className="band-result-label">{words.result}</span> <InlineText text={shown.result} />
        </p>
      )}
    </Section>
  );
}

function Notes({ notes, className }: { notes: PageNote[]; className?: string }) {
  return (
    <ul className={className}>
      {notes.map((note) => (
        <li key={note.text}>
          <InlineText text={note.text} />
          {note.children.length > 0 && <Notes notes={note.children} />}
        </li>
      ))}
    </ul>
  );
}
