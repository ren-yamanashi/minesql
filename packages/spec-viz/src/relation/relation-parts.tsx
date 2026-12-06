import type { ReactNode } from "react";
import type { RelationParts, ShownSection } from "../../site/relation-content.ts";
import { Band } from "../layout/byte-layouts.tsx";
import { oneRow } from "../layout/pieces.ts";
import { Section } from "../ui/section.tsx";
import { SpecBlocks } from "./spec-blocks.tsx";
import { InlineText } from "./spec-markdown.tsx";

/** Why the relation is what it is: its features, then how it differs from what came before, a row for each point. */
export function Why({ why }: { why: RelationParts["why"] }) {
  return (
    <Section className="relation-part" heading={why.heading} headingClassName="relation-part-heading">
      <SpecBlocks blocks={why.features} level={2} />
      <div className="spec-table relation-comparison">
        <table>
          <thead>
            <tr>
              {why.columns.map((column) => (
                <th key={column}>{column}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {why.rows.map(([name = "", ...cells]) => (
              <tr key={name}>
                <th scope="row">{name}</th>
                {cells.map((cell, index) => (
                  <td key={index}>
                    <InlineText text={cell} />
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Section>
  );
}

/** The frame: the band of its fields beside an example of a frame, and the rest of the section around them. */
export function Frame({ frame }: { frame: RelationParts["inside"]["frame"] }) {
  return (
    <Section
      className="relation-part-section"
      id={frame.anchor}
      heading={frame.heading}
      headingClassName="relation-section-heading"
    >
      <SpecBlocks blocks={frame.before} level={3} />
      <div className="relation-frame beside">
        {frame.band && (
          <div className="relation-frame-band">
            <Band
              table={frame.band}
              perRow={oneRow(frame.band.fields)}
              wordBreaks
              onOpen={() => undefined}
              bandRef={() => undefined}
            />
          </div>
        )}
        <div className="relation-frame-beside">
          <SpecBlocks blocks={frame.beside} level={3} />
        </div>
      </div>
      <SpecBlocks blocks={frame.after} level={3} />
    </Section>
  );
}

interface ShownProps {
  shown: ShownSection;
  /** Drawn under the section's heading. */
  lead?: ReactNode;
  /** The diagrams of the section drawn beside its text instead of among it. */
  aside?: boolean;
}

/** A section of the specification under its heading, its body as the specification writes it. */
export function Shown({ shown, lead, aside = false }: ShownProps) {
  const diagrams = shown.blocks.filter((block) => block.kind === "diagram");
  const text = shown.blocks.filter((block) => block.kind !== "diagram");
  return (
    <Section
      className="relation-part-section"
      id={shown.anchor}
      heading={shown.heading}
      headingClassName="relation-section-heading"
    >
      {lead}
      {aside ? (
        <div className="relation-aside">
          <SpecBlocks blocks={diagrams} level={3} />
          <SpecBlocks blocks={text} level={3} />
        </div>
      ) : (
        <SpecBlocks blocks={shown.blocks} level={3} letters={shown.letters} />
      )}
    </Section>
  );
}
