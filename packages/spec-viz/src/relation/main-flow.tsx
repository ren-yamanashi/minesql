import { use } from "react";
import texts from "virtual:ui-texts";
import type { RelationParts } from "../../site/relation-content.ts";
import { allSteps } from "../../site/sequences.ts";
import { fill } from "../../site/ui-texts.ts";
import { SequencePlayer } from "../sequence/sequence-player.tsx";
import type { Visit } from "../sequence/walk.ts";
import { Button } from "../ui/button.tsx";
import { PageLink } from "../ui/frame.tsx";
import { StepItem } from "../ui/list.tsx";
import { NavigateContext } from "../ui/navigate.ts";
import { Section } from "../ui/section.tsx";
import { SpecBlocks } from "./spec-blocks.tsx";
import { InlineText } from "./spec-markdown.tsx";

type Flow = RelationParts["inside"]["flow"];

/**
 * The main flow: its sequence diagram on a stage, and beside it the steps the notes of the stage begin, the one the
 * stage is in opened with what it says and the table of its subsection. The step whose note opens a child page (see
 * site/stages.ts) has the link to that page. A step's heading moves the stage to the step.
 */
export function MainFlow({ flow }: { flow: Flow }) {
  const { sequence } = flow;
  return (
    <Section
      className="relation-part-section"
      id={flow.anchor}
      heading={flow.heading}
      headingClassName="relation-section-heading"
    >
      <p className="relation-hint">{flow.hint}</p>
      <SpecBlocks blocks={flow.intro} level={3} />
      {sequence && (
        <SequencePlayer
          sequence={sequence}
          tables={[]}
          beside={(shown, seek) => (
            <Steps
              flow={flow}
              current={currentStep(flow, shown)}
              onSeek={(heading) => seek((step) => step.kind === "note" && step.text.startsWith(heading))}
            />
          )}
        />
      )}
    </Section>
  );
}

/** The step of the last note the stage has shown that begins a step. */
function currentStep(flow: Flow, shown: Visit[]): string | undefined {
  const notes = shown.flatMap(({ step }) => (step.kind === "note" ? [step.text] : []));
  for (const note of notes.toReversed()) {
    const step = flow.steps.find((candidate) => note.startsWith(candidate.heading));
    if (step) return step.heading;
  }
  return undefined;
}

interface StepsProps {
  flow: Flow;
  current: string | undefined;
  /** Moves the stage to the note the step begins with. */
  onSeek: (heading: string) => void;
}

function Steps({ flow, current, onSeek }: StepsProps) {
  const navigate = use(NavigateContext);
  const notes = allSteps(flow.sequence?.nodes ?? []).flatMap((step) => (step.kind === "note" ? [step] : []));
  return (
    <ol className="flow-steps">
      {flow.steps.map((step) => {
        const now = step.heading === current;
        const page = notes.find((note) => note.text.startsWith(step.heading))?.page;
        return (
          <StepItem key={step.heading} className={now ? "flow-step flow-step-current" : "flow-step"} current={now}>
            <Button kind="plain" className="flow-step-heading" onClick={() => onSeek(step.heading)}>
              {step.heading}
            </Button>
            {now && (
              <div className="flow-step-body">
                <p>
                  <InlineText text={step.text} />
                </p>
                {step.extra.length > 0 && <SpecBlocks blocks={step.extra} level={4} />}
                {page && navigate && (
                  <p className="child-link">
                    <PageLink path={page.path} navigate={navigate}>
                      {fill(texts.chrome.child, { title: page.title })}
                    </PageLink>
                  </p>
                )}
              </div>
            )}
          </StepItem>
        );
      })}
    </ol>
  );
}
