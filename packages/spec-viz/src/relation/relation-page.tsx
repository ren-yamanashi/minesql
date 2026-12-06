import type { ReactNode } from "react";
import type { RelationContent, RelationSection } from "../../site/relations.ts";
import { SequencePlayer } from "../sequence/sequence-player.tsx";
import { ClassDiagram } from "./class-diagram.tsx";

/** The page of a relation: the sequence diagrams played on stages, then the classDiagrams drawn as they are. */
export function RelationPage({ relation }: { relation: RelationContent }) {
  return (
    <div className="relation-card">
      <Section id="relation-sequences" section={relation.sequences}>
        {relation.sequences.diagrams.map((sequence) => (
          <SequencePlayer key={sequence.id} sequence={sequence} tables={[]} />
        ))}
      </Section>
      <Section id="relation-classes" section={relation.classes}>
        {relation.classes.diagrams.map((diagram) => (
          <ClassDiagram key={diagram.id} diagram={diagram} />
        ))}
      </Section>
    </div>
  );
}

function Section({ id, section, children }: { id: string; section: RelationSection<unknown>; children: ReactNode }) {
  return (
    <section className="flows relation-section" aria-labelledby={id}>
      <div className="flows-head">
        <h2 id={id} className="flows-heading">
          {section.heading}
        </h2>
        <p className="flows-hint">{section.hint}</p>
      </div>
      {children}
    </section>
  );
}
