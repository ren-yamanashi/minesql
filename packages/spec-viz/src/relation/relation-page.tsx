import { Fragment, useState } from "react";
import texts from "virtual:ui-texts";
import type { SitePage } from "../../site/pages.ts";
import { anchorOf } from "../../site/relation-blocks.ts";
import type { RelationShown } from "../../site/relation-split.ts";
import { fill } from "../../site/ui-texts.ts";
import { Notes } from "../flow/process-flows.tsx";
import { Button } from "../ui/button.tsx";
import { PageLink } from "../ui/frame.tsx";
import { scrollBehavior } from "../ui/motion.ts";
import { Section } from "../ui/section.tsx";
import { ClassDiagram } from "./class-diagram.tsx";
import { JourneyMap } from "./journey-map.tsx";
import { MainFlow } from "./main-flow.tsx";
import { Frame, Shown, Why } from "./relation-parts.tsx";
import { LinksContext } from "./spec-markdown.tsx";

const scrollTo = (anchor: string) =>
  document.getElementById(anchor)?.scrollIntoView({ behavior: scrollBehavior(), block: "start" });

interface RelationPageProps {
  relation: RelationShown;
  onOpenOverview: () => void;
  /** The page's child pages, each linked to after the section `after` names. */
  links: NonNullable<SitePage["childLinks"]>;
  navigate: (path: string) => void;
}

/**
 * The parts of a relation's texts a page shows, in the order of what they answer: what the relation is for and why,
 * where it is in the whole, what is inside it (the main flow and the frame), then the details. The map of where it is
 * opens the overview. The notes keyed by a section of the parts, then the links to the child pages that name it, stand
 * at the end of that section.
 */
export function RelationPage({ relation, onOpenOverview, links, navigate }: RelationPageProps) {
  const { parts, classes } = relation;
  const { why, journey, inside, details } = parts;
  const { flow, frame } = inside ?? {};
  const [cameFromFlow, setCameFromFlow] = useState(false);
  const after = (anchor: string) => [
    ...Object.entries(relation.notes ?? {})
      .filter(([id]) => anchorOf(id) === anchor)
      .map(([id, notes]) => <Notes key={id} notes={notes} className="flow-notes" />),
    ...links
      .filter((link) => anchorOf(link.after) === anchor)
      .map((link) => (
        <p className="child-link" key={link.path}>
          <PageLink path={link.path} navigate={navigate}>
            {fill(texts.chrome.child, { title: link.title })}
          </PageLink>
        </p>
      )),
  ];
  return (
    <LinksContext value={{ letters: [], anchors: parts.anchors }}>
      <div className="relation-card">
        {parts.purpose && <p className="relation-purpose">{parts.purpose}</p>}
        {why && <Why why={why} />}
        {journey && (
          <Section className="relation-part" heading={journey.heading} headingClassName="relation-part-heading">
            <div className="relation-journey beside">
              <figure className="relation-map">
                <JourneyMap viewId={journey.mapView} label={journey.map} onOpen={onOpenOverview} />
                <figcaption>{journey.map}</figcaption>
              </figure>
              <Shown shown={journey.layers} aside />
            </div>
            {after(journey.layers.anchor)}
          </Section>
        )}
        {inside && (
          <Section className="relation-part" heading={inside.heading} headingClassName="relation-part-heading">
            {flow && (
              <>
                <MainFlow
                  flow={flow}
                  onGo={() => {
                    if (!flow.next) return;
                    setCameFromFlow(true);
                    scrollTo(flow.next.anchor);
                  }}
                />
                {after(flow.anchor)}
              </>
            )}
            {frame && (
              <>
                <Frame frame={frame} />
                {after(frame.anchor)}
              </>
            )}
          </Section>
        )}
        {details && (
          <Section className="relation-part" heading={details.heading} headingClassName="relation-part-heading">
            {details.sections.map((shown) => (
              <Fragment key={shown.id}>
                <Shown
                  shown={shown}
                  lead={
                    cameFromFlow &&
                    flow?.next &&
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
                {after(shown.anchor)}
              </Fragment>
            ))}
            {classes && classes.diagrams.length > 0 && (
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
            )}
            {details.notes && (
              <>
                <Shown shown={details.notes} />
                {after(details.notes.anchor)}
              </>
            )}
          </Section>
        )}
      </div>
    </LinksContext>
  );
}
