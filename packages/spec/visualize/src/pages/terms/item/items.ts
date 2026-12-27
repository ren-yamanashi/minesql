import { btreeModel } from "../../../model/model";

export type Source = { section: string; lines: number[] };
export type Sources = Source | Source[];
export type Link = { to: string; part?: string; from?: string; as: string };
export type Ref = { kind: string; target: string };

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
export type Responsibility = { name?: string; text: string; links?: Link[] };

/** The items of a model that a link can name, by the key of the model that holds them. */
export type Items = {
  flows: Record<string, Flow>;
  rules: Record<string, Rule>;
  elements: Record<string, Element>;
  relations: Record<string, Relation>;
  layouts: Record<string, Layout>;
  terms: Record<string, Term>;
  responsibilities: Record<string, Responsibility>;
};

export type ItemKind = keyof Items;

export const btreeItems: Items = btreeModel;
