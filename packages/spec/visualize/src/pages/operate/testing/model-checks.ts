import { btreeModel } from "../../../model/model";
import type { RuleRef } from "../model-text";
import type { Frame } from "../simulate/trace";

type FlowStep = { next?: string; yes?: string; no?: string };
type FrameVisit = Frame["path"][number];

/** The pairs of steps of one flow and one level that follow each other without an edge in the model. */
export function missingEdges(frames: readonly Pick<Frame, "level" | "path">[]): string[] {
  const last = new Map<string, FrameVisit>();
  return frames.flatMap(({ level, path }) =>
    path.flatMap((visit) => {
      const steps = (btreeModel.flows as Record<string, { steps: Record<string, FlowStep> }>)[visit.flow].steps;
      if (steps[visit.step] === undefined) return [`no step ${visit.flow}.${visit.step}`];
      const run = `${visit.flow}/${level}`;
      const from = last.get(run);
      last.set(run, visit);
      if (from === undefined) return [];
      const { next, yes, no } = steps[from.step];
      const expected = from.answer === undefined ? next : from.answer === "yes" ? yes : no;
      // An operation can pass the same level again, and then the flow starts over
      if (expected === visit.step || expected === undefined) return [];
      return [`${visit.flow}: ${from.step} -> ${visit.step}`];
    }),
  );
}

/** Whether the model has the rule, and the case or the row that the step names. */
export function isInModel({ rule: id, part }: RuleRef): boolean {
  const rule = (btreeModel.rules as Record<string, unknown>)[id] as Record<string, unknown> | undefined;
  const [field, name] = part?.split(".") ?? [];
  if (rule === undefined || field === undefined) return rule !== undefined;
  if (field === "otherwise") return rule.otherwise !== undefined;
  const parts = rule[field] as { key?: string[] }[] | undefined;
  return parts?.some(({ key }, at) => key?.includes(name) || String(at + 1) === name) ?? false;
}
