import { fadedColorName, fadedHex, neutralColor } from "./colors.ts";
import { parentOf } from "./elements.ts";
import { moreViewId, viewTag } from "./module-view.ts";
import { titleSize } from "./title-size.ts";
import type { C4Model, C4Relation, C4View, ViewInclude } from "./types.ts";

/** What these views read of a child page (see site/children.ts). */
interface ChildOf {
  module: string;
  id: string;
  parent: string;
  document?: string;
  sections?: string[];
  element?: string;
  view?: string;
}

/** What these views read of a module: its slug and its further diagrams. */
interface ModuleOf {
  slug: string;
  moreFlowcharts?: { document?: string; part?: string }[];
}

/**
 * The further diagrams drawn into the module's first one, each keyed by its view: the diagram of the parts of another
 * document of the module (not of a part of the storage engine) whose 構成要素 section no child page shows, so that the
 * module's page shows it among the module's parts.
 */
export function mergedViews(modules: ModuleOf[], children: ChildOf[]): Map<string, string> {
  return new Map(
    modules.flatMap((module) =>
      (module.moreFlowcharts ?? []).flatMap((more, index): [string, string][] => {
        if (more.part !== undefined || more.document === undefined) return [];
        const parts = `${more.document}#構成要素`;
        const shown = children.some(
          (child) =>
            child.module === module.slug && (child.document === more.document || child.sections?.includes(parts)),
        );
        return shown ? [] : [[moreViewId(module.slug, index), module.slug]];
      }),
    ),
  );
}

/**
 * The model with each further diagram of `merged` (see mergedViews) drawn into the module's first view: the elements
 * the first view does not include, and the further diagram's relations.
 */
export function withMergedViews(model: C4Model, merged: Map<string, string>): C4Model {
  if (merged.size === 0) return model;
  const tagOf = new Map(model.views.map((view) => [view.id, view.tag]));
  const retag = new Map([...merged].map(([from, to]) => [tagOf.get(from), tagOf.get(to)]));
  const views = model.views.flatMap((view) => {
    if (merged.has(view.id)) return [];
    const added = model.views.filter((other) => merged.get(other.id) === view.id);
    const include = [...view.include];
    for (const entry of added.flatMap((other) => other.include)) {
      if (!include.some((own) => own.fqn === entry.fqn)) include.push(entry);
    }
    return [added.length === 0 ? view : { ...view, include }];
  });
  const relations = model.relations.map((relation) => {
    const tag = retag.get(relation.tag);
    return tag === undefined ? relation : { ...relation, tag };
  });
  return { ...model, relations, views };
}

/**
 * The model with the view of each child page of an element (`element`, see site/children.ts), scoped to the element:
 * the element as the first view of the page above draws it, at least at the size `small` so that it is larger than the
 * others, and faded, the elements it goes with in that view: those its relations there join it to (of its module or of
 * another), the element it is inside and those inside it, with its relations to them. Throws, listing every one, when
 * the element is not in the first view of the page above.
 */
export function withElementViews(model: C4Model, children: ChildOf[]): C4Model {
  const errors: string[] = [];
  const colors = { ...model.colors };
  const relations: C4Relation[] = [];
  const views: C4View[] = [];
  const colorOf = new Map(model.elements.map((element) => [element.fqn, element.color]));
  const fade = (entry: ViewInclude): ViewInclude => {
    const base = colorOf.get(entry.fqn);
    const faded = fadedColorName(base);
    colors[faded] ??= fadedHex((base && model.colors[base]) ?? neutralColor);
    return { ...entry, faded };
  };
  const depth = (child: ChildOf) => child.id.split("/").length;
  for (const child of [...children].sort((a, b) => depth(a) - depth(b))) {
    const { element, view: id } = child;
    if (element === undefined || id === undefined) continue;
    const all = [...model.views, ...views];
    const above = all.find((view) => (view.page ?? view.id) === child.parent);
    const subject = above?.include.find((entry) => entry.fqn === element);
    const module = model.views.find((view) => view.id === child.module)?.of;
    if (!above || !subject || module === undefined) {
      errors.push(`${child.id} element: ${element} is not an element of the first diagram of the page above`);
      continue;
    }
    const drawn = model.relations.filter((relation) => relation.tag === above.tag);
    const own = drawn.filter((relation) => relation.source === element || relation.target === element);
    const joined = own.map((relation) => (relation.source === element ? relation.target : relation.source));
    const inside = above.include.filter((entry) => parentOf(entry.fqn) === element).map((entry) => entry.fqn);
    const holder = parentOf(element);
    const partners = new Set(
      [...joined, ...inside, ...(holder === undefined ? [] : [holder])].filter((fqn) => fqn !== module),
    );
    const named = subject.title ?? model.elements.find((found) => found.fqn === element)?.title ?? element;
    const sized = titleSize(named);
    // The page above may draw the element faded and sized, as a partner of the element of its own page.
    const { faded: _fadedAbove, size: _sizeAbove, ...strong } = subject;
    const include = [
      { ...strong, size: sized === "xsmall" ? ("small" as const) : sized },
      ...above.include
        .filter((entry) => partners.has(entry.fqn))
        .map(({ faded: _faded, size: _size, ...entry }) => fade(entry)),
    ];
    const fqns = new Set(include.map((entry) => entry.fqn));
    const tag = viewTag(id);
    relations.push(
      ...own
        .filter((relation) => fqns.has(relation.source) && fqns.has(relation.target))
        .map((relation) => ({ ...relation, tag })),
    );
    const title = named.replaceAll("\n", "");
    views.push({ id, of: element, page: child.id, title, direction: above.direction, tag, include });
  }
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return { ...model, colors, relations: [...model.relations, ...relations], views: [...model.views, ...views] };
}
