import { btreeModel } from "../../model/model";
import type { RuleRef, TreeStep } from "./example";

type FlowStep = { kind: string; text?: string; question?: string; next?: string; yes?: string; no?: string };
type Flow = { name: string; steps: Record<string, FlowStep> };

type Clause = { when?: string; then: string | string[] };
type Row = { key?: string[]; value?: string[] };
type Rule = {
  on?: string;
  name?: string;
  statement?: string;
  when?: string;
  then?: string | string[];
  otherwise?: string | string[];
  cases?: Clause[];
  rows?: Row[];
};

const flows = btreeModel.flows as Record<string, Flow>;
const rules = btreeModel.rules as unknown as Record<string, Rule>;

export type PathStep = { id: string; text: string; answer?: "はい" | "いいえ" };

export function flowOf(id: string): Flow {
  const flow = flows[id];
  if (flow === undefined) throw new Error(`no flow: ${id}`);
  return flow;
}

function flowStep(flow: string, id: string): FlowStep {
  const step = flowOf(flow).steps[id];
  if (step === undefined) throw new Error(`no step of ${flow}: ${id}`);
  return step;
}

const idsOf = (step: TreeStep): string[] => [...(step.passes ?? []), step.step];

/** The step the same flow takes next at the same level, which tells the answer of a decision. */
function idAfter(steps: readonly TreeStep[], index: number): string | undefined {
  const { flow, level } = steps[index];
  const following = steps.slice(index + 1).find((step) => step.flow === flow && step.level === level);
  return following === undefined ? undefined : idsOf(following)[0];
}

/** The steps of the flow that one change of the tree stands for, with the sentences of the model. */
export function pathOf(steps: readonly TreeStep[], index: number): PathStep[] {
  const { flow } = steps[index];
  const ids = idsOf(steps[index]);
  return ids.map((id, at) => {
    const step = flowStep(flow, id);
    const next = ids[at + 1] ?? idAfter(steps, index);
    const text = step.text ?? step.question ?? id;
    if (step.kind !== "decision" || next === undefined) return { id, text };
    return { id, text, answer: next === step.yes ? "はい" : "いいえ" };
  });
}

/** The pairs of steps that follow each other in the example without an edge in the flow of the model. */
export function missingEdges(steps: readonly TreeStep[]): { from: string; to: string; gap?: string }[] {
  const last = new Map<string, string>();
  return steps.flatMap((step) => {
    const run = `${step.flow}/${step.level}`;
    return idsOf(step).flatMap((to) => {
      const from = last.get(run);
      last.set(run, to);
      if (from === undefined) return [];
      const { next, yes, no } = flowStep(step.flow, from);
      return [next, yes, no].includes(to) ? [] : [{ from, to, gap: step.gap }];
    });
  });
}

const sentence = (text: string | string[] | undefined): string =>
  Array.isArray(text) ? text.join("、") : (text ?? "");

const clauseText = (when: string | undefined, then: string | string[] | undefined): string =>
  [when, sentence(then)].filter(Boolean).join(" → ");

/** The sentence of a rule, or of the part of it that an example names. */
export function ruleText({ rule: id, part }: RuleRef): string {
  const rule = rules[id];
  if (rule === undefined) throw new Error(`no rule: ${id}`);
  const [field, name] = part?.split(".") ?? [];
  if (field === "otherwise") {
    const others = (rule.cases ?? []).map(({ when }) => `「${when}」`).join("");
    return clauseText(`${others}に当たらない`, rule.otherwise);
  }
  if (field === "cases") {
    const clause = rule.cases?.[Number(name) - 1];
    return clauseText(clause?.when, clause?.then);
  }
  if (field === "rows") {
    const row = rule.rows?.find((candidate) => candidate.key?.includes(name));
    return row === undefined ? "" : `${rule.name}: ${sentence(row.key)} → ${sentence(row.value)}`;
  }
  return rule.statement ?? clauseText(rule.when ?? rule.on, rule.then);
}
