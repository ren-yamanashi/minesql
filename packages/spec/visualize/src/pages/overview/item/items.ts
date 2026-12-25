import { btreeModel } from "../../../model/model";

export type Source = { section: string; lines: number[] };
export type Sources = Source | Source[];
export type Link = { to: string; part?: string; from?: string; as: string };
export type Ref = { kind: string; target: string };
export type Reason = { part?: string; kind: string; text: string; when?: string };
export type Quantity = { part?: string; subject: string; op: string; value: number | string; unit?: string };

export type Element = {
  name: string;
  parent?: string;
  boundary: boolean;
  summary?: string;
  refs?: Ref[];
  links?: Link[];
};
export type Relation = { from: string; to: string; label?: string; links?: Link[] };
export type Step = { text?: string; question?: string; links?: Link[] };
export type Flow = { of: string; name: string; steps: Record<string, Step>; links?: Link[] };
export type Rule = {
  of: string;
  shape: string;
  on?: string;
  name?: string;
  statement?: string;
  when?: string;
  then?: string | string[];
  links?: Link[];
};
export type Layout = { of: string; name: string; links?: Link[] };
export type Term = { of: string; name: string; definition: string; source: Sources; links?: Link[] };
export type Rationale = {
  of: string;
  on?: string;
  claim: string;
  because?: string[];
  sequence?: string[];
  reasons?: Reason[];
  quantities?: Quantity[];
  source: Sources;
  links?: Link[];
};
export type Responsibility = {
  of: string;
  does: boolean;
  name?: string;
  on?: string;
  text: string;
  cases?: { when: string; then: string | string[] }[];
  quantities?: Quantity[];
  reasons?: Reason[];
  refs?: Ref[];
  source: Sources;
  links?: Link[];
};

/** The items of a model that a link can name, by the key of the model that holds them. */
export type Items = {
  flows: Record<string, Flow>;
  rules: Record<string, Rule>;
  elements: Record<string, Element>;
  relations: Record<string, Relation>;
  layouts: Record<string, Layout>;
  terms: Record<string, Term>;
  responsibilities: Record<string, Responsibility>;
  rationales: Record<string, Rationale>;
};

export type ItemKind = keyof Items;

export const btreeItems: Items = btreeModel;
