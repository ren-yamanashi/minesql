import { layoutModel } from "./layout-model";
import { nestingsOf, type Nesting } from "./nesting";

export const nestings: Nesting[] = nestingsOf(layoutModel);

export const nameOf = (id: string): string => layoutModel.layouts[id].name;

export const titles = Object.keys(layoutModel.layouts).map(nameOf);

/** The layouts of the inside of a field, for the links on the field. */
export function insideOf(host: string, field: string): Nesting[] {
  return nestings.filter((nesting) => nesting.host === host && nesting.field === field);
}
