import { href, hrefWith, type Route } from "../../route/route";
import { layoutModel } from "./layout-model";
import { holdingsOf, nestingsOf, type Nesting } from "./nesting";

export const nestings: Nesting[] = nestingsOf(layoutModel);
export const holdings = holdingsOf(layoutModel, nestings);

export const nameOf = (id: string): string => layoutModel.layouts[id].name;

export const fieldCount = (id: string): string => `${layoutModel.layouts[id].fields.length} 欄`;

/** The layouts of the inside of a field, for the links on the field. */
export function insideOf(host: string, field: string): Nesting[] {
  return nestings.filter((nesting) => nesting.host === host && nesting.field === field);
}

/** The layout page with the choices of the current view kept. */
export function layoutHref(route: Route, layout: string | undefined, field?: string): string {
  return route.page === "layouts" ? hrefWith(route, { layout, field }) : href("layouts", { layout, field });
}
