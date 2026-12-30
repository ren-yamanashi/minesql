import { btreeModel } from "../../model/model";

export type Result = string | string[];
export type Source = { section: string; lines: number[] };
export type Link = { to: string; part?: string; from?: string; as: string };
export type Quantity = {
  part?: string;
  subject: string;
  op: string;
  value: number | string;
  unit?: string;
  rounding?: string;
  given?: string;
};
export type Reason = { part?: string; kind: string; text: string; when?: string };
export type Latch = {
  part?: string;
  action: string;
  on: string;
  mode?: string;
  orStronger?: boolean;
  at?: string;
  until?: string;
};
export type ExampleStep =
  | string
  | { subject?: string; expression?: string; equals?: number | string; concludes?: string };
export type Example = {
  title?: string;
  part?: string;
  given: string;
  steps?: ExampleStep[];
  result: Result;
  reasons?: Reason[];
};
export type Bounds = { min?: number | string; max?: number | string; unit?: string };
export type InMySQL = { part?: string; text: string };
export type FormulaTerm = { term: string; meaning: string };

type Common = {
  of: string;
  on?: string;
  source: Source | Source[];
  quantities?: Quantity[];
  reasons?: Reason[];
  latches?: Latch[];
  actor?: string;
  recipient?: string;
  notes?: string[];
  examples?: Example[];
  refs?: { kind: string; target: string }[];
  links?: Link[];
  inMySQL?: InMySQL[];
};

export type Reaction = Common & { shape: "reaction"; on: string; when?: string; then: Result };
export type Invariant = Common & {
  shape: "invariant";
  statement: string;
  sequence?: string[];
  terms?: FormulaTerm[];
  bounds?: Bounds;
  exceptions?: { when: string; statement: string; bounds?: Bounds }[];
};
export type LookupRow = {
  key: string[];
  value: string[];
  notes?: string[];
  examples?: Example[];
  byteOrder?: "big" | "little";
};
export type Lookup = Common & {
  shape: "lookup";
  name: string;
  keys: string[];
  values: string[];
  rows: LookupRow[];
  otherwise?: string;
};
export type OrderedTrial = Common & {
  shape: "ordered-trial";
  cases: { when: string; then: Result }[];
  otherwise: Result;
};
export type Formula = Common & {
  shape: "formula";
  name: string;
  meaning?: string;
  expression: string;
  rounding?: "floor" | "ceil" | "round";
  terms?: FormulaTerm[];
};
export type DecisionTable = Common & {
  shape: "decision-table";
  hitPolicy: "first" | "unique";
  conditions: string[];
  terms?: FormulaTerm[];
  rows: { when: ("yes" | "no" | "any")[]; then: Result }[];
};
export type RuleBody = Reaction | Invariant | Lookup | OrderedTrial | Formula | DecisionTable;
export type Form = RuleBody["shape"];
export type Rule = RuleBody & { id: string };

type ElementBody = { name: string; parent?: string; boundary: boolean };

// The type inferred from the JSON is a union of each rule's own literal shape, which cannot be narrowed by `shape`
const ruleBodies = btreeModel.rules as unknown as Record<string, RuleBody>;
const elementBodies = btreeModel.elements as unknown as Record<string, ElementBody>;

export const rules: Rule[] = Object.entries(ruleBodies).map(([id, body]) => ({ ...body, id }));

export const ruleById: ReadonlyMap<string, Rule> = new Map(rules.map((rule) => [rule.id, rule]));

export type ElementInfo = { id: string; name: string; depth: number };

const depthOf = (id: string): number => {
  const parent = elementBodies[id].parent;
  return parent === undefined ? 0 : 1 + depthOf(parent);
};

/** The elements that have a rule, in the order of the model. */
export const elements: ElementInfo[] = Object.entries(elementBodies)
  .filter(([id]) => rules.some((rule) => rule.of === id))
  .map(([id, body]) => ({ id, name: body.name, depth: depthOf(id) }));

export const elementName = (id: string): string => elementBodies[id]?.name ?? id;

/** What MySQL does instead of what the rule, or the part of it, says. */
export function inMySQLOf({ of, inMySQL }: RuleBody, part?: string): string {
  const found = inMySQL?.find((one) => one.part === part);
  if (found === undefined) throw new Error(`no inMySQL in a rule of ${of}: ${part ?? "the whole"}`);
  return found.text;
}

export const toList = <Item>(value: Item | Item[] | undefined): Item[] => {
  if (value === undefined) return [];
  return Array.isArray(value) ? value : [value];
};
