import { type ReactNode, useState } from "react";
import type { RelationContent } from "../../site/relations.ts";
import { ClassDiagram } from "./class-diagram.tsx";
import { JourneyMap } from "./journey-map.tsx";
import { MainFlow } from "./main-flow.tsx";
import { Frame, Shown, Why } from "./relation-parts.tsx";
import { LinksContext } from "./spec-markdown.tsx";

const scrollTo = (anchor: string) =>
  document.getElementById(anchor)?.scrollIntoView({ behavior: "smooth", block: "start" });

/**
 * The page of a relation, in the order of what it answers: what it is for and why, where it is in the whole, what is
 * inside it (the main flow and the frame), then the details. The map of where it is opens the overview.
 */
export function RelationPage({ relation, onOpenOverview }: { relation: RelationContent; onOpenOverview: () => void }) {
  const { parts, classes } = relation;
  const { flow, frame } = parts.inside;
  const [cameFromFlow, setCameFromFlow] = useState(false);
  return (
    <LinksContext value={{ letters: [], anchors: parts.anchors }}>
      <div className="relation-card">
        <p className="relation-purpose">{parts.purpose}</p>
        <Why why={parts.why} />
        <Part id="relation-journey" heading={parts.journey.heading}>
          <div className="relation-journey beside">
            <figure className="relation-map">
              <JourneyMap viewId={parts.journey.mapView} label={parts.journey.map} onOpen={onOpenOverview} />
              <figcaption>{parts.journey.map}</figcaption>
            </figure>
            <Shown shown={parts.journey.layers} aside />
          </div>
        </Part>
        <Part id="relation-inside" heading={parts.inside.heading}>
          <MainFlow
            flow={flow}
            onGo={() => {
              setCameFromFlow(true);
              scrollTo(flow.next.anchor);
            }}
          />
          <Frame frame={frame} />
        </Part>
        <Part id="relation-details" heading={parts.details.heading}>
          {parts.details.sections.map((shown) => (
            <Shown
              key={shown.id}
              shown={shown}
              lead={
                cameFromFlow &&
                shown.anchor === flow.next.anchor && (
                  <button
                    type="button"
                    className="flow-button relation-back"
                    onClick={() => {
                      setCameFromFlow(false);
                      scrollTo(flow.anchor);
                    }}
                  >
                    {flow.next.back}
                  </button>
                )
              }
            />
          ))}
          <div className="relation-part-section">
            <h3 className="relation-section-heading">{classes.heading}</h3>
            <p className="relation-hint">{classes.hint}</p>
            {classes.diagrams.map((diagram) => (
              <ClassDiagram key={diagram.id} diagram={diagram} />
            ))}
          </div>
          <Shown shown={parts.details.notes} />
        </Part>
      </div>
    </LinksContext>
  );
}

function Part({ id, heading, children }: { id: string; heading: string; children: ReactNode }) {
  return (
    <section className="relation-part" aria-labelledby={id}>
      <h2 id={id} className="relation-part-heading">
        {heading}
      </h2>
      {children}
    </section>
  );
}
