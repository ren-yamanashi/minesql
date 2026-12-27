import { type Field, layoutModel } from "./layout-model";
import { nestingsOf, type Nesting } from "./nesting";
import { startOfPosition } from "./position";

export const nestings: Nesting[] = nestingsOf(layoutModel);

export const nameOf = (id: string): string => layoutModel.layouts[id].name;

export const titles = Object.keys(layoutModel.layouts).map(nameOf);

/** The field before the origin that only the records in the leaves of a clustered index have. */
export const ROW_VERSION = "行バージョン";

/** The condition of a field. One with a fixed position takes its bytes even when the condition does not hold. */
export function conditionOf({ at, when }: Field): string | undefined {
  if (when === undefined) return undefined;
  return `${startOfPosition(at) === undefined ? "あるとき" : "使うとき"}: ${when}`;
}

/** The layouts of the inside of a field, for the links on the field. */
export function insideOf(host: string, field: string): Nesting[] {
  return nestings.filter((nesting) => nesting.host === host && nesting.field === field);
}
