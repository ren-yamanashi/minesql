import { flushSync } from "react-dom";
import type { SitePage } from "../../site/pages.ts";
import { diagramOf, opener, relationLine, type ScreenRect, shownDiagram, type XYFlow } from "./diagrams.ts";

// The diagram's card carries the view transition name while the root has this attribute, and a marker placed over the
// module's element in the overview carries it otherwise (styles/transition.css). The element itself cannot: LikeC4
// draws it in a shadow root, and the browser does not capture a name given inside one.
const cardAttribute = "data-zoom-card";

let active: ViewTransition | undefined;

/**
 * Shows the page `to` in place of `from` by `show`. From the overview to a module's page, the module's diagram grows
 * out of the module's element in the overview; back to the overview, it shrinks into the element. A relation's page
 * grows out of, and shrinks into, the relation's line.
 */
export function changePage(from: SitePage, to: SitePage, show: () => void): void {
  if (!("startViewTransition" in document)) show();
  else if (from.path === "/" && to.path !== "/") expand(to, show);
  else if (from.path !== "/" && to.path === "/") shrink(from, show);
  else show();
}

/** Settles when the last change of the page by `changePage` has finished its transition (at once when none runs). */
export function pageChanged(): Promise<void> {
  return active ? active.finished.catch(() => undefined) : Promise.resolve();
}

function expand(page: SitePage, show: () => void) {
  const overview = shownDiagram("index");
  const rect = overview && openerOf(overview, page);
  if (!rect) {
    show();
    return;
  }
  const marker = placeMarker(rect);
  run(async () => {
    marker.remove();
    flushSync(show);
    document.documentElement.setAttribute(cardAttribute, "");
    if (!page.relation) await diagramOf(page.viewId);
  });
}

function shrink(page: SitePage, show: () => void) {
  document.documentElement.setAttribute(cardAttribute, "");
  let marker: HTMLElement | undefined;
  run(
    async () => {
      document.documentElement.removeAttribute(cardAttribute);
      flushSync(show);
      const rect = openerOf(await diagramOf("index"), page);
      if (rect) marker = placeMarker(rect);
    },
    () => marker?.remove(),
  );
}

function openerOf(overview: XYFlow, page: SitePage): ScreenRect | undefined {
  return page.relation ? relationLine(overview, page.relation.ends) : opener(overview, page.viewId);
}

function run(update: () => Promise<void>, cleanUp?: () => void) {
  const transition = document.startViewTransition(update);
  active = transition;
  void transition.finished.finally(() => {
    cleanUp?.();
    if (active === transition) document.documentElement.removeAttribute(cardAttribute);
  });
}

function placeMarker(rect: ScreenRect): HTMLElement {
  const marker = document.createElement("div");
  marker.className = "zoom-marker";
  Object.assign(marker.style, {
    left: `${rect.left}px`,
    top: `${rect.top}px`,
    width: `${rect.width}px`,
    height: `${rect.height}px`,
  });
  document.body.append(marker);
  return marker;
}
