import type { ReactNode } from "react";
import type { Scenario, ScenarioSet } from "../../extract/scenarios.ts";
import { BoxesView } from "./boxes-view.tsx";
import { ListView } from "./list-view.tsx";
import { stackRoom } from "./scenario-layout.ts";
import { StackAxis, StackView } from "./stack-view.tsx";
import { stateAt } from "./walk.ts";

/** Whether the states are drawn across the whole row above the steps, rather than above the current step. */
export const spansRow = (set: ScenarioSet): boolean => set.draw !== "stack";

interface ScenarioStateProps {
  set: ScenarioSet;
  /** The index of the chosen scenario. */
  chosen: number;
  at: number;
  /** The column of the grid the state is drawn in (see scenarioPlace). */
  column: number | string;
}

/**
 * The state of the chosen scenario after `at` steps, in the way of drawing of the set: a stack above the current step
 * with its axis, or rows of boxes or a list across the row.
 */
export function ScenarioState({ set, chosen, at, column }: ScenarioStateProps) {
  if (set.draw === "stack") {
    const scenario = set.scenarios[chosen] ?? set.scenarios[0];
    if (!scenario) return null;
    return (
      <>
        <StackAxis stack={set.words} />
        <div className="scenario-state" style={{ gridColumn: column }}>
          <StackView
            stack={set.words}
            before={at === 0 ? undefined : stateAt(scenario, at - 1)}
            after={stateAt(scenario, at)}
            room={stackRoom(set)}
          />
        </div>
      </>
    );
  }
  if (set.draw === "boxes") {
    const scenario = set.scenarios[chosen] ?? set.scenarios[0];
    return (
      scenario && (
        <EveryState scenario={scenario} at={at} column={column}>
          {(before, after) => <BoxesView words={set.words} before={before} after={after} />}
        </EveryState>
      )
    );
  }
  const scenario = set.scenarios[chosen] ?? set.scenarios[0];
  return (
    scenario && (
      <EveryState scenario={scenario} at={at} column={column}>
        {(before, after) => <ListView list={set.words} before={before} after={after} />}
      </EveryState>
    )
  );
}

interface EveryStateProps<State> {
  scenario: Scenario<State>;
  at: number;
  column: number | string;
  children: (before: State | undefined, after: State) => ReactNode;
}

/**
 * Every state of the scenario drawn in one place, all but the one after `at` steps hidden: the place keeps the room of
 * the largest, so that the drawing and the steps below it do not move as the playback goes on.
 */
function EveryState<State>({ scenario, at, column, children }: EveryStateProps<State>) {
  const states = [scenario.start, ...scenario.steps.map((step) => step.state)];
  return (
    <div className="scenario-state scenario-state-row" style={{ gridColumn: column }}>
      {states.map((state, index) => (
        <div className={index === at ? "scenario-shown" : "scenario-room"} key={index}>
          {children(index === 0 ? undefined : states[index - 1], state)}
        </div>
      ))}
    </div>
  );
}
