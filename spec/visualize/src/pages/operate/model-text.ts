import { btreeModel } from "../../model/model";

export type RuleRef = { rule: string; part?: string };

export type FlowStep = { kind: string; text?: string; question?: string; next?: string; yes?: string; no?: string };
export type Flow = { name: string; steps: Record<string, FlowStep> };
/** The flows of the model of one module, by their names. */
export type Flows = Record<string, Flow>;

export const btreeFlows = btreeModel.flows as Flows;
