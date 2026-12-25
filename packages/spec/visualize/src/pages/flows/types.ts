import { btreeModel } from "../../model/model";

export type LinkKind = "uses" | "refines" | "follows" | "precedes" | "next";
export type Link = { to: string; part?: string; from?: string; as: LinkKind };
export type Result = string | string[];
export type Source = { section: string; lines: number[] };

export type Quantity = {
  part?: string;
  subject: string;
  op: string;
  value: number | string;
  unit?: string;
  rounding?: "floor" | "ceil" | "round";
  given?: string;
};

export type Reason = {
  part?: string;
  kind: "because" | "purpose" | "use" | "consequence";
  text: string;
  when?: string;
};

export type Latch = {
  action: "acquire" | "release" | "hold";
  on: string;
  mode?: string;
  orStronger?: boolean;
  at?: string;
  until?: string;
};

export type Example = {
  title?: string;
  given: string;
  steps?: (string | { subject?: string; expression?: string; equals?: number | string; concludes?: string })[];
  result: Result;
  reasons?: Reason[];
};

type Annotated = {
  quantities?: Quantity[];
  reasons?: Reason[];
  latches?: Latch[];
  actor?: string;
  recipient?: string;
  notes?: string[];
  links?: Link[];
};

type StepBase = Annotated & { mode?: "optimistic" | "pessimistic"; phase?: string };
export type ActionStep = StepBase & { kind: "action"; text: string; next?: string };
export type DecisionStep = StepBase & { kind: "decision"; question: string; yes?: string; no?: string };
export type Step = ActionStep | DecisionStep;

export type Flow = Annotated & {
  of: string;
  name: string;
  trigger?: Result;
  target?: string;
  yields?: string;
  steps: Record<string, Step>;
  examples?: Example[];
  source: Source | Source[];
};

/** A rule with the keys of every shape, of which each shape fills its own. */
export type Rule = {
  of: string;
  shape: string;
  on?: string;
  name?: string;
  statement?: string;
  expression?: string;
  when?: string;
  then?: Result;
  cases?: { when: string; then: Result }[];
  otherwise?: Result;
  conditions?: string[];
  keys?: string[];
  values?: string[];
  rows?: { when?: string[]; then?: Result; key?: string[]; value?: string[] }[];
  links?: Link[];
};

type Named = { name: string; links?: Link[] };

export type Model = {
  module: { name: string; file: string };
  elements: Record<string, Named & { summary?: string; boundary: boolean }>;
  relations: Record<string, { from: string; to: string; label?: string; links?: Link[] }>;
  responsibilities: Record<string, { name?: string; text: string; links?: Link[] }>;
  terms: Record<string, Named & { definition: string }>;
  rationales: Record<string, { claim: string; links?: Link[] }>;
  layouts: Record<string, Named>;
  rules: Record<string, Rule>;
  flows: Record<string, Flow>;
};

// The type inferred from the JSON is a union per item, which has no common optional keys to read
export const model = btreeModel as unknown as Model;

export const stepText = (step: Step): string => (step.kind === "decision" ? step.question : step.text);

export const listOf = <T>(value: T | T[] | undefined): T[] => {
  if (value === undefined) return [];
  return Array.isArray(value) ? value : [value];
};

/** Splits "rules.search-mode" into the kind and the key, where the key may itself hold dots. */
export function splitTarget(to: string): { kind: string; key: string } {
  const dot = to.indexOf(".");
  return dot < 0 ? { kind: to, key: "" } : { kind: to.slice(0, dot), key: to.slice(dot + 1) };
}

export const stepOfPart = (part: string | undefined): string | undefined =>
  part?.startsWith("steps.") ? part.slice("steps.".length) : undefined;
