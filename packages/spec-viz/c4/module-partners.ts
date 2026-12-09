import { fadedEntry } from "./colors.ts";
import { parentOf } from "./elements.ts";
import type { C4Model, C4View } from "./types.ts";

/**
 * The model with the diagrams of each module's page (the first one, scoped to the module's element, and those drawn
 * below it) drawing faded, in the element's own color made pale, every element outside the module: what the module
 * exchanges with. An element is outside the module unless the element of the module it is inside is the page's own: the
 * element of another module the module's element holds (the SQL parser inside the internal session) is outside it, as
 * an element the module's element does not hold is. `outside` names, by their fqns keyed by the page, the elements a
 * page draws faded too though the model puts them in the module, such as a part its 構成要素 list says is another
 * module's in words the model does not read. Throws, listing every one, when `outside` is of a page that draws no
 * module's diagram, or names an element twice, the module's own element, an element outside the module already, or one
 * none of the page's diagrams draws.
 */
export function withModulePartners(model: C4Model, outside: Record<string, string[]>): C4Model {
  const elements = new Map(model.elements.map((element) => [element.fqn, element]));
  const moduleOf = (fqn: string): string | undefined => {
    for (let at: string | undefined = fqn; at !== undefined; at = parentOf(at)) {
      if (elements.get(at)?.kind === "container") return at;
    }
    return undefined;
  };
  const owners = new Map(
    model.views.flatMap((view) =>
      view.page === undefined && view.of !== undefined && elements.get(view.of)?.kind === "container"
        ? [[view.id, view.of] as const]
        : [],
    ),
  );
  const errors = Object.entries(outside).flatMap(([page, named]) => {
    const own = owners.get(page);
    if (own === undefined) return [`${page} outside: the page draws no module's diagram`];
    const drawn = new Set(
      model.views
        .filter((view) => (view.page ?? view.id) === page)
        .flatMap((view) => view.include.map(({ fqn }) => fqn)),
    );
    return named.flatMap((fqn, index) => {
      if (named.indexOf(fqn) !== index) return [`${page} outside: ${fqn} is named twice`];
      if (fqn === own) return [`${page} outside: ${fqn} is the module itself`];
      if (!drawn.has(fqn)) return [`${page} outside: ${fqn} is in no diagram of the page`];
      if (moduleOf(fqn) !== own) return [`${page} outside: ${fqn} is outside the module already`];
      return [];
    });
  });
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  const colors = { ...model.colors };
  const views = model.views.map((view): C4View => {
    const page = view.page ?? view.id;
    const own = owners.get(page);
    if (own === undefined) return view;
    const named = new Set(outside[page] ?? []);
    const include = view.include.map((entry) =>
      moduleOf(entry.fqn) === own && !named.has(entry.fqn)
        ? entry
        : fadedEntry(entry, elements.get(entry.fqn)?.color, colors),
    );
    return { ...view, include };
  });
  return { ...model, colors, views };
}
