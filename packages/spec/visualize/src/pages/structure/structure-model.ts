import { btreeModel } from "../../model/model";

export type Source = { section: string; lines: number[] };
export type Link = { to: string; part?: string; as: string };
export type Ref = { kind: string; target: string };
export type Kind = { summary?: string };
export type Attribute = { summary?: string; note?: string; values?: string[]; when?: string };

export type Element = {
  name: string;
  parent?: string;
  boundary: boolean;
  summary?: string;
  lifetime?: string;
  kinds?: Record<string, Kind>;
  attributes?: Record<string, Attribute>;
  links?: Link[];
  refs?: Ref[];
  source: Source | Source[];
};

export type Relation = { from: string; to: string; label?: string; count?: number | string; source: Source | Source[] };

export type StructureModel = {
  module: { file: string };
  elements: Record<string, Element>;
  relations: Record<string, Relation>;
  rules: Record<string, { of: string }>;
};

// The types inferred from the JSON differ from item to item, by the optional fields each one has
const whole = btreeModel as unknown as StructureModel;

const own = Object.entries(whole.elements).filter(([, element]) => !element.boundary);
const isOwn = (id: string): boolean => own.some(([other]) => other === id);

// What is outside the module has no model of its own yet, so only one side of its relations is known
export const structureModel: StructureModel = {
  ...whole,
  elements: Object.fromEntries(own),
  relations: Object.fromEntries(Object.entries(whole.relations).filter(([, { from, to }]) => isOwn(from) && isOwn(to))),
};

export const isSameOrInside = (id: string, ancestor: string): boolean =>
  id === ancestor || id.startsWith(`${ancestor}.`);
