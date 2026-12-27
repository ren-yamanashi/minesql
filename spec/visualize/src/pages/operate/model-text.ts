import { btreeModel } from "../../model/model";

export type RuleRef = { rule: string; part?: string };

type FlowStep = { kind: string; text?: string; question?: string; next?: string; yes?: string; no?: string };
type Flow = { name: string; steps: Record<string, FlowStep> };

const flows = btreeModel.flows as Record<string, Flow>;

export function flowOf(id: string): Flow {
  const flow = flows[id];
  if (flow === undefined) throw new Error(`no flow: ${id}`);
  return flow;
}
