import { btreeModel } from "../../model/model";

export type Unit = "byte" | "bit";
export type Direction = "forward" | "backward";

export type Position =
  | number
  | string
  | { offset?: number; offsets?: number[]; bits?: string; order?: number; after?: string; before?: string };

export type Part = { name: string; size?: number | string; unit?: Unit; bits?: string; value?: number | string };

export type Field = {
  name: string;
  at: Position;
  size?: number | string;
  unit: Unit;
  meaning?: string;
  when?: string;
  until?: string;
  byteOrder?: "big" | "little";
  grows?: Direction;
  parts?: Part[];
  values?: Record<string, string>;
  flags?: Record<string, string>;
};

export type Link = { to: string; part?: string; from?: string; as: string };

export type Source = { section: string; lines: number[] };

export type Layout = {
  of: string;
  name: string;
  base: string;
  given?: string;
  byteOrder?: "big" | "little";
  direction?: Direction;
  fields: Field[];
  links?: Link[];
  source: Source | Source[];
};

export type Step = { text?: string; question?: string; links?: Link[] };

/** An item of any other collection. Which of the texts it has differs by the collection and by the shape of a rule. */
export type Item = {
  of?: string;
  name?: string;
  shape?: string;
  statement?: string;
  on?: string;
  when?: string;
  then?: string | string[];
  claim?: string;
  text?: string;
  definition?: string;
  steps?: Record<string, Step>;
  links?: Link[];
};

export type Relation = { from: string; to: string; label?: string; links?: Link[] };

export type LayoutModel = {
  module: { name: string; file: string };
  layouts: Record<string, Layout>;
  elements: Record<string, Item>;
  relations: Record<string, Relation>;
  rules: Record<string, Item>;
  terms: Record<string, Item>;
  flows: Record<string, Item>;
  rationales: Record<string, Item>;
  responsibilities: Record<string, Item>;
};

// The type inferred from the JSON has one member per item, so the optional fields of the schema are lost in it
export const layoutModel = btreeModel as unknown as LayoutModel;

export const fieldPart = (name: string): string => `fields.${name}`;

/** The name of the field that the part of a link points at, or undefined when it points at something else. */
export function fieldOfPart(part: string | undefined): string | undefined {
  return part?.startsWith("fields.") ? part.slice("fields.".length) : undefined;
}
