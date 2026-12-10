import type { C4Model } from "./types.ts";

/**
 * The boxes that open pages by themselves: the box of the element each view of the model is scoped to (`of`) on every
 * other view that draws the element, since LikeC4 opens the view scoped to an element from any view that draws the
 * element. The page a box opens is the one with the view at its top: the page of `pages` (each with the view at its
 * top) whose view it is, else the page of the view's id (a module's page).
 */
export function elementOpeners(
  model: C4Model,
  pages: { id: string; view?: string }[],
): { view: string; element: string; page: string }[] {
  return model.views.flatMap(({ id: own, of: element }) => {
    if (element === undefined) return [];
    const page = pages.find((one) => one.view === own)?.id ?? own;
    return model.views
      .filter((view) => view.id !== own && view.include.some((entry) => entry.fqn === element))
      .map((view) => ({ view: view.id, element, page }));
  });
}

/**
 * The model with the box of each element a page's texts name in `openedBy` (keyed by the page, then by the view, one
 * element or a list of them) opening the view at the top of that page (`viewOf` gives it, undefined for a page that
 * draws none): the element of that view navigates to it in place of the view it opens by itself. Throws, listing every
 * mismatch: a view the model does not have, an element the view does not draw, a page with no view at its top, a box
 * that opens another page by itself (`openers`, see elementOpeners), a box two pages name, and an element a list names
 * again.
 */
export function withOpenedBy(
  model: C4Model,
  openedBy: Record<string, Record<string, string | string[]>>,
  viewOf: (page: string) => string | undefined,
  openers: { view: string; element: string; page: string }[] = [],
): C4Model {
  const errors: string[] = [];
  const targets = new Map<string, Map<string, string>>();
  for (const [page, boxes] of Object.entries(openedBy)) {
    const target = viewOf(page);
    if (target === undefined || !model.views.some((view) => view.id === target)) {
      errors.push(`${page} openedBy: the page draws no diagram at its top for a box to open`);
      continue;
    }
    for (const [viewId, named] of Object.entries(boxes)) {
      const where = `${page} openedBy ${viewId}`;
      const view = model.views.find((candidate) => candidate.id === viewId);
      if (!view) errors.push(`${where}: ${viewId} is not a diagram of the site`);
      const elements = typeof named === "string" ? [named] : named;
      const own = targets.get(viewId) ?? new Map<string, string>();
      for (const [index, element] of elements.entries()) {
        if (elements.indexOf(element) < index) {
          errors.push(`${where}: ${element} is named again in the list`);
          continue;
        }
        if (view?.include.every((entry) => entry.fqn !== element)) errors.push(`${where}: ${element} is not in it`);
        const opened = openers.find(
          (opener) => opener.view === viewId && opener.element === element && opener.page !== page,
        )?.page;
        if (opened !== undefined) errors.push(`${where}: ${element} opens ${opened}`);
        if (own.has(element)) errors.push(`${where}: ${element} opens another page`);
        own.set(element, target);
      }
      targets.set(viewId, own);
    }
  }
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return {
    ...model,
    views: model.views.map((view) => {
      const own = targets.get(view.id);
      if (!own) return view;
      return {
        ...view,
        include: view.include.map((entry) => {
          const navigateTo = own.get(entry.fqn);
          return navigateTo === undefined ? entry : { ...entry, navigateTo };
        }),
      };
    }),
  };
}
