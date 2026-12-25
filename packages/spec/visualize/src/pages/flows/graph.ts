import { movesOf, type Move } from "./moves";
import { splitTarget, stepOfPart, stepText, type Model, type Step } from "./types";

/** One step inside a box. `number` is its place in the order the model writes the steps. */
export type Line = { step: string; number: number; text: string; phase?: string; moves: Move[] };

export type Box = {
  id: string;
  kind: "actions" | "decision" | "unstated";
  lines: Line[];
  isStart: boolean;
  isEnd: boolean;
};

export type Arrow = {
  id: string;
  from: string;
  to: string;
  kind: "next" | "yes" | "no" | "rule";
  /** The rule that changes where the flow goes, for an arrow of kind "rule". */
  rule?: string;
};

export type FlowGraph = { boxes: Box[]; arrows: Arrow[] };

type StepArrow = Omit<Arrow, "id">;

function stepArrows(steps: [string, Step][]): StepArrow[] {
  return steps.flatMap(([id, step]): StepArrow[] => {
    if (step.kind === "action") return step.next === undefined ? [] : [{ from: id, to: step.next, kind: "next" }];
    return [
      { from: id, to: step.yes ?? unstatedId(id, "yes"), kind: "yes" },
      { from: id, to: step.no ?? unstatedId(id, "no"), kind: "no" },
    ];
  });
}

const unstatedId = (step: string, answer: "yes" | "no"): string => `${step}:${answer}`;

function unstatedBoxes(steps: [string, Step][]): Box[] {
  return steps.flatMap(([id, step]) => {
    if (step.kind !== "decision") return [];
    const missing = (["yes", "no"] as const).filter((answer) => step[answer] === undefined);
    return missing.map((answer): Box => {
      return { id: unstatedId(id, answer), kind: "unstated", lines: [], isStart: false, isEnd: false };
    });
  });
}

/** Rules that detail a step of the flow and send the flow to another step in some of their cases. */
function ruleArrows(model: Model, flowId: string): StepArrow[] {
  const arrows = Object.entries(model.rules).flatMap(([rule, { links = [] }]) => {
    const stepsOf = (as: string): string[] =>
      links
        .filter(
          (link) => link.as === as && splitTarget(link.to).kind === "flows" && splitTarget(link.to).key === flowId,
        )
        .flatMap((link) => stepOfPart(link.part) ?? []);
    const targets = [...new Set(stepsOf("next"))];
    return stepsOf("refines").flatMap((from) => targets.map((to): StepArrow => ({ from, to, kind: "rule", rule })));
  });
  return arrows;
}

/** Puts a run of actions with no way in or out between them into one group. */
function groupSteps(steps: [string, Step][], arrows: StepArrow[], grouped: boolean): string[][] {
  const byId = new Map(steps);
  const into = Map.groupBy(arrows, (arrow) => arrow.to);
  const outOf = Map.groupBy(arrows, (arrow) => arrow.from);
  const before = (id: string): string | undefined => {
    const [only, ...others] = into.get(id) ?? [];
    if (!grouped || only === undefined || others.length > 0 || only.kind !== "next") return undefined;
    // The flow also enters at its first step, which no arrow shows
    if (id === steps[0][0]) return undefined;
    if (byId.get(id)?.kind !== "action" || outOf.get(only.from)?.length !== 1) return undefined;
    return only.from;
  };
  const after = new Map(steps.flatMap(([id]) => (before(id) === undefined ? [] : [[before(id), id] as const])));
  const heads = steps.map(([id]) => id).filter((id) => before(id) === undefined);
  const runFrom = (id: string): string[] => {
    const next = after.get(id);
    return next === undefined ? [id] : [id, ...runFrom(next)];
  };
  return heads.map(runFrom);
}

/** The boxes and arrows of a flow. `grouped` puts consecutive actions into one box. */
export function graphOf(model: Model, flowId: string, grouped: boolean): FlowGraph {
  const steps = Object.entries(model.flows[flowId].steps);
  const byId = new Map(steps);
  const moves = movesOf(model).filter((move) => move.from === flowId);
  const all = [...stepArrows(steps), ...ruleArrows(model, flowId)];
  const groups = groupSteps(steps, all, grouped);
  const numbers = new Map(steps.map(([id], index) => [id, index + 1]));

  const lineOf = (id: string): Line => {
    const step = byId.get(id);
    if (step === undefined) throw new Error(`flow ${flowId} has no step ${id}`);
    return {
      step: id,
      number: numbers.get(id) ?? 0,
      text: stepText(step),
      phase: step.phase,
      moves: moves.filter((move) => move.step === id),
    };
  };
  const boxes = groups.map((ids): Box => {
    const last = ids[ids.length - 1];
    return {
      id: ids[0],
      kind: byId.get(ids[0])?.kind === "decision" ? "decision" : "actions",
      lines: ids.map(lineOf),
      isStart: ids[0] === steps[0][0],
      isEnd: !all.some((arrow) => arrow.from === last),
    };
  });

  const boxOf = new Map(groups.flatMap((ids) => ids.map((id) => [id, ids[0]] as const)));
  const place = (id: string): string => boxOf.get(id) ?? id;
  const inside = (arrow: StepArrow): boolean =>
    arrow.kind === "next" && place(arrow.from) === place(arrow.to) && place(arrow.to) !== arrow.to;
  const arrows = all
    .filter((arrow) => !inside(arrow))
    .map((arrow): Arrow => {
      return { ...arrow, id: `${arrow.from}-${arrow.kind}-${arrow.to}`, from: place(arrow.from), to: place(arrow.to) };
    });
  return { boxes: [...boxes, ...unstatedBoxes(steps)], arrows };
}
