import { useMemo, useState } from "react";
import texts from "virtual:ui-texts";
import type { StateTransition } from "../../extract/state-diagram.ts";
import type { PageStateDiagram } from "../../site/states.ts";
import { fill } from "../../site/ui-texts.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { announcement } from "../ui/announcement.ts";
import { Figure } from "../ui/figure.tsx";
import { useFocusAfterChoice } from "../ui/focus.ts";
import { PlayerBar } from "../ui/player-bar.tsx";
import { Section } from "../ui/section.tsx";
import { TextAlternative } from "../ui/text-alternative.tsx";
import { useViewport } from "../viewport/viewport.ts";
import { StateMap } from "./state-map.tsx";
import { StateBox } from "./state-parts.tsx";
import { stateHint, stateText, stateWords } from "./state-text.ts";
import { walkStates } from "./walk.ts";

const words = texts.states;

/**
 * A state diagram of the specification laid out to show its main path and where every state leads, with the current
 * state on it: the reader chooses a transition from the current state by its label, and the current state moves along
 * it. Below it, the states of something else the section lists, and the section's text the drawing does not say.
 */
export function StatePlayer({ diagram }: { diagram: PageStateDiagram }) {
  const [path, setPath] = useState<string[]>([]);
  const narrow = useViewport() === "narrow";
  const walk = walkStates(diagram, path);
  const named = useMemo(() => stateWords(diagram.states, words), [diagram]);
  const sideNamed = useMemo(() => stateWords(diagram.sideStates?.states ?? [], words), [diagram]);

  const focus = useFocusAfterChoice(path, walk.ended);

  const move = (next: string[]) => {
    focus.chose();
    setPath(next);
  };
  const status =
    path.length === 0 ? words.guide : fill(walk.ended ? words.ended : words.current, { state: named(walk.current) });
  const title = diagram.title || words.diagram;

  const body = (
    <>
      <PlayerBar
        name={title}
        ready
        playing={false}
        ended={walk.ended}
        canBack={path.length > 0}
        canForward={false}
        status={status}
        announcement={announcement(
          texts.announce,
          status,
          walk.last ? { template: "vertex", values: { label: walk.last.label } } : undefined,
        )}
        onBack={() => (path.length === 1 ? move([]) : setPath(path.slice(0, -1)))}
        onRestart={() => move([])}
        restartRef={focus.restart}
      />
      <Figure name={fill(texts.figure.stateDiagram, { title })}>
        <TextAlternative groups={stateText(diagram, named, words)} />
        <StateMap
          diagram={diagram}
          walk={walk}
          named={named}
          narrow={narrow}
          onChoose={(transition: StateTransition) => move([...path, transition.id])}
          ref={focus.choices}
          currentRef={focus.current}
        />
      </Figure>
      {diagram.sideStates && (
        <Section className="state-side" heading={diagram.sideStates.title} headingClassName="state-side-title">
          <div className="state-side-boxes">
            {diagram.sideStates.states.map((state) => (
              <StateBox
                key={state.id}
                state={state}
                reach="idle"
                place={{}}
                hint={stateHint(`${diagram.id} side`, state, sideNamed(state.id))}
              />
            ))}
          </div>
        </Section>
      )}
      {diagram.events && (
        <div className="state-events">
          <p className="state-events-title">{diagram.events.title}</p>
          <ul>
            {diagram.events.items.map((item) => (
              <li key={item}>
                <InlineText text={item} />
              </li>
            ))}
          </ul>
        </div>
      )}
    </>
  );
  // The other states of the section are under the diagram's title, a level below it.
  return diagram.title ? (
    <Section
      className={narrow ? "flow state-player-narrow" : "flow"}
      heading={diagram.title}
      headingClassName="flow-title"
    >
      {body}
    </Section>
  ) : (
    <div className={narrow ? "flow state-player-narrow" : "flow"}>{body}</div>
  );
}
