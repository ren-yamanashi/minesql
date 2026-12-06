import { useState } from "react";
import type { RelationContent } from "../../site/relations.ts";
import { Button } from "../ui/button.tsx";
import { scrollBehavior } from "../ui/motion.ts";
import { Section } from "../ui/section.tsx";
import { ClassDiagram } from "./class-diagram.tsx";
import { JourneyMap } from "./journey-map.tsx";
import { MainFlow } from "./main-flow.tsx";
import { Frame, Shown, Why } from "./relation-parts.tsx";
import { LinksContext } from "./spec-markdown.tsx";

const scrollTo = (anchor: string) =>
  document.getElementById(anchor)?.scrollIntoView({ behavior: scrollBehavior(), block: "start" });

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
        <Section className="relation-part" heading={parts.journey.heading} headingClassName="relation-part-heading">
          <div className="relation-journey beside">
            <figure className="relation-map">
              <JourneyMap viewId={parts.journey.mapView} label={parts.journey.map} onOpen={onOpenOverview} />
              <figcaption>{parts.journey.map}</figcaption>
            </figure>
            <Shown shown={parts.journey.layers} aside />
          </div>
        </Section>
        <Section className="relation-part" heading={parts.inside.heading} headingClassName="relation-part-heading">
          <MainFlow
            flow={flow}
            onGo={() => {
              setCameFromFlow(true);
              scrollTo(flow.next.anchor);
            }}
          />
          <Frame frame={frame} />
        </Section>
        <Section className="relation-part" heading={parts.details.heading} headingClassName="relation-part-heading">
          {parts.details.sections.map((shown) => (
            <Shown
              key={shown.id}
              shown={shown}
              lead={
                cameFromFlow &&
                shown.anchor === flow.next.anchor && (
                  <Button
                    className="relation-back"
                    onClick={() => {
                      setCameFromFlow(false);
                      scrollTo(flow.anchor);
                    }}
                  >
                    {flow.next.back}
                  </Button>
                )
              }
            />
          ))}
          <Section
            className="relation-part-section"
            heading={classes.heading}
            headingClassName="relation-section-heading"
          >
            <p className="relation-hint">{classes.hint}</p>
            {classes.diagrams.map((diagram) => (
              <ClassDiagram key={diagram.id} diagram={diagram} />
            ))}
          </Section>
          <Shown shown={parts.details.notes} />
        </Section>
      </div>
    </LinksContext>
  );
}
