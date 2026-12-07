import { type CSSProperties, useEffect, useLayoutEffect, useRef, useState } from "react";
import texts from "virtual:ui-texts";
import type { PageScenarios } from "../../site/scenarios.ts";
import { fill } from "../../site/ui-texts.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { ChoiceGroup } from "../ui/choice-group.tsx";
import { Decor } from "../ui/decor.tsx";
import { Figure } from "../ui/figure.tsx";
import { NamedList, StepItem } from "../ui/list.tsx";
import { PlayerBar } from "../ui/player-bar.tsx";
import { Heading } from "../ui/section.tsx";
import { scenarioPlace, scenarioWidths, stackRoom, stepsSideBySide } from "./scenario-layout.ts";
import { stepAnnouncement } from "./scenario-text.ts";
import { StackAxis, StackView } from "./stack-view.tsx";
import { scenarioStatus, stateAt } from "./walk.ts";

/** How long the playback stays on a step: time to read the step and the state after it. */
const stepMilliseconds = 1800;
const words = texts.scenarios;

/**
 * The scenarios of a model played step by step: the reader chooses a scenario, then plays its steps with the controls
 * of the other playbacks. The steps run side by side, each with what comes back once it is played, and the state after
 * the current step is drawn above it (where the steps do not fit side by side, they run down below the state).
 */
export function ScenarioPlayer({ scenarios }: { scenarios: PageScenarios }) {
  const { id, title, set } = scenarios;
  const grid = useRef<HTMLDivElement>(null);
  const [fits, setFits] = useState<(steps: number) => boolean>(() => () => false);
  const [chosen, setChosen] = useState(0);
  const [at, setAt] = useState(0);
  const [playing, setPlaying] = useState(false);
  const scenario = set.scenarios[chosen] ?? set.scenarios[0];
  const count = scenario?.steps.length ?? 0;
  const ended = at >= count;
  const running = playing && !ended;

  useLayoutEffect(() => {
    const element = grid.current;
    if (!element) return;
    const rem = Number.parseFloat(getComputedStyle(document.documentElement).fontSize);
    const observer = new ResizeObserver(([entry]) => {
      const width = entry?.contentRect.width ?? 0;
      setFits(() => (steps: number) => stepsSideBySide(width, steps, rem));
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    if (!running) return;
    const timer = setTimeout(() => setAt((current) => Math.min(current + 1, count)), stepMilliseconds);
    return () => clearTimeout(timer);
  }, [running, at, count]);

  if (!scenario) return null;
  const go = (to: number) => {
    setPlaying(false);
    setAt(Math.max(0, Math.min(to, count)));
  };
  const status = scenarioStatus(at, count, { step: words.step, ended: texts.playback.ended });
  const down = !fits(count);
  const place = scenarioPlace(count, at, down);
  const { axis, gap } = scenarioWidths;
  const name = title || words.scenarios;
  return (
    <div className="flow scenario">
      {title && <Heading className="flow-title">{title}</Heading>}
      <p className="scenario-hint">{words.hint}</p>
      <ChoiceGroup
        legend={words.choose}
        name={id}
        options={set.scenarios.map((option, index) => ({
          value: String(index),
          label: <InlineText text={option.name} />,
        }))}
        chosen={String(chosen)}
        onChoose={(value) => {
          setChosen(Number(value));
          go(0);
        }}
      />
      {scenario.point && (
        <p className="scenario-point">
          <InlineText text={scenario.point} />
        </p>
      )}
      <PlayerBar
        name={name}
        ready
        playing={running}
        ended={ended}
        canBack={at > 0}
        canForward={!ended}
        status={status}
        announcement={stepAnnouncement(set, chosen, at, status, words)}
        onPlay={() => {
          if (ended) setAt(0);
          setPlaying(true);
        }}
        onPause={() => setPlaying(false)}
        onBack={() => go(at - 1)}
        onForward={() => go(at + 1)}
        onRestart={() => go(0)}
      />
      <Figure name={title ? fill(words.figure, { title }) : name}>
        <div
          ref={grid}
          className={down ? "scenario-grid scenario-grid-down" : "scenario-grid"}
          style={
            {
              gridTemplateColumns: place.columns,
              "--scenario-axis": `${axis}rem`,
              "--scenario-gap": `${gap}rem`,
            } as CSSProperties
          }
        >
          <StackAxis stack={set.words} />
          <div className="scenario-state" style={{ gridColumn: place.stateColumn }}>
            <StackView
              stack={set.words}
              before={at === 0 ? undefined : stateAt(scenario, at - 1)}
              after={stateAt(scenario, at)}
              room={stackRoom(set)}
            />
          </div>
          <NamedList className="scenario-steps" name={words.steps}>
            <StepItem className={stepClass(0, at)} current={at === 0}>
              <span className="scenario-action">{words.start}</span>
            </StepItem>
            {scenario.steps.map((step, index) => (
              <StepItem key={`${chosen} ${index}`} className={stepClass(index + 1, at)} current={index + 1 === at}>
                <span className="scenario-number">{index + 1}</span>
                <span className="scenario-action">
                  <InlineText text={step.action} />
                </span>
                {step.result && (
                  <span className="scenario-result">
                    <Decor className="scenario-arrow">→</Decor>
                    <InlineText text={step.result} />
                  </span>
                )}
              </StepItem>
            ))}
          </NamedList>
        </div>
      </Figure>
    </div>
  );
}

/** The step played last is the current one; the ones after it are not played yet, and keep what comes back hidden. */
function stepClass(step: number, at: number): string {
  if (step === at) return "scenario-step scenario-current";
  return step < at ? "scenario-step" : "scenario-step scenario-ahead";
}
