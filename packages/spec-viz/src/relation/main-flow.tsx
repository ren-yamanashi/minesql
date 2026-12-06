import type { RelationParts } from "../../site/relation-content.ts";
import { SequencePlayer } from "../sequence/sequence-player.tsx";
import type { Visit } from "../sequence/walk.ts";
import { SpecBlocks } from "./spec-blocks.tsx";
import { InlineText } from "./spec-markdown.tsx";

type Flow = RelationParts["inside"]["flow"];

/**
 * The main flow: its sequence diagram on a stage, and beside it the steps the notes of the stage begin, the one the
 * stage is in opened with what it says and the table of its subsection. The step that leads on to another stage has
 * the button that goes there. A step's heading moves the stage to the step.
 */
export function MainFlow({ flow, onGo }: { flow: Flow; onGo: () => void }) {
  const { sequence } = flow;
  return (
    <div className="relation-part-section" id={flow.anchor}>
      <h3 className="relation-section-heading">{flow.heading}</h3>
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
              onGo={onGo}
              onSeek={(heading) => seek((step) => step.kind === "note" && step.text.startsWith(heading))}
            />
          )}
        />
      )}
    </div>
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
  onGo: () => void;
  /** Moves the stage to the note the step begins with. */
  onSeek: (heading: string) => void;
}

function Steps({ flow, current, onGo, onSeek }: StepsProps) {
  return (
    <ol className="flow-steps">
      {flow.steps.map((step) => {
        const now = step.heading === current;
        return (
          <li key={step.heading} className={now ? "flow-step flow-step-current" : "flow-step"} aria-current={now}>
            <button type="button" className="flow-step-heading" onClick={() => onSeek(step.heading)}>
              {step.heading}
            </button>
            {now && (
              <div className="flow-step-body">
                <p>
                  <InlineText text={step.text} />
                </p>
                {step.extra.length > 0 && <SpecBlocks blocks={step.extra} level={4} />}
                {step.heading === flow.next.step && (
                  <button type="button" className="flow-button relation-go" onClick={onGo}>
                    {flow.next.go}
                  </button>
                )}
              </div>
            )}
          </li>
        );
      })}
    </ol>
  );
}
