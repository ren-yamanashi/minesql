import { fieldOfPart, type Layout, type LayoutModel, type Link } from "./layout-model";

/** `child` is the layout of the inside of a field of `host`, or of a part of that field. */
export type Nesting = {
  host: string;
  field: string;
  part?: string;
  child: string;
  /** The rule between them, when the child is one case of a rule about the field. */
  via?: string;
};

/** The element of `host` has the element of `child`, and the model names no field for it. */
export type Holding = { host: string; child: string; label: string };

const layoutId = (to: string): string | undefined =>
  to.startsWith("layouts.") ? to.slice("layouts.".length) : undefined;

type Target = { host: string; field: string };

function refinedFields(links: Link[] | undefined): Target[] {
  return (links ?? []).flatMap((link) => {
    const host = layoutId(link.to);
    const field = fieldOfPart(link.part);
    return link.as === "refines" && host !== undefined && field !== undefined ? [{ host, field }] : [];
  });
}

function refining(model: LayoutModel, child: string, layout: Layout): Nesting[] {
  const direct = refinedFields(layout.links).map((target) => ({ ...target, child }));
  const byRule = (layout.links ?? [])
    .filter((link) => link.as === "refines" && link.to.startsWith("rules."))
    .flatMap((link) => {
      const via = link.to.slice("rules.".length);
      return refinedFields(model.rules[via]?.links).map((target) => ({ ...target, child, via }));
    });
  return [...direct, ...byRule];
}

/** The links of a layout do not say which field they come from, so the field is the one that has the name of the child. */
function byName(model: LayoutModel, child: string, layout: Layout): Nesting[] {
  const names = new Set(refinedFields(layout.links).map((target) => target.field));
  const element = model.elements[layout.of]?.name;
  if (element !== undefined) names.add(element);
  return Object.entries(model.layouts)
    .filter(([host, { links }]) => host !== child && links?.some((link) => layoutId(link.to) === child && !link.part))
    .flatMap(([host, { fields }]) =>
      fields.flatMap((field) => [
        ...(names.has(field.name) ? [{ host, field: field.name, child }] : []),
        ...(field.parts ?? [])
          .filter((part) => names.has(part.name))
          .map((part) => ({ host, field: field.name, part: part.name, child })),
      ]),
    );
}

const keyOf = ({ host, field, part, child }: Nesting): string => [host, field, part, child].join("\n");

export function nestingsOf(model: LayoutModel): Nesting[] {
  const found = new Map<string, Nesting>();
  const layouts = Object.entries(model.layouts);
  const all = [
    ...layouts.flatMap(([id, layout]) => refining(model, id, layout)),
    ...layouts.flatMap(([id, layout]) => byName(model, id, layout)),
  ];
  for (const nesting of all) {
    if (!found.has(keyOf(nesting))) found.set(keyOf(nesting), nesting);
  }
  return [...found.values()];
}

// Relations have no kind in the model, so the label is what tells having from pointing at
const holds = (label: string | undefined): label is string => label?.endsWith("持つ") ?? false;

/** Layouts that are inside no field, under the layouts of the element that has theirs. */
export function holdingsOf(model: LayoutModel, nestings: Nesting[]): Holding[] {
  const nested = new Set(nestings.map((nesting) => nesting.child));
  const layouts = Object.entries(model.layouts).filter(([id]) => !nested.has(id));
  return Object.values(model.relations).flatMap(({ from, to, label }) => {
    if (!holds(label) || from === to) return [];
    const hosts = layouts.filter(([, layout]) => layout.of === from);
    const children = layouts.filter(([, layout]) => layout.of === to);
    return hosts.flatMap(([host]) => children.map(([child]) => ({ host, child, label })));
  });
}

/** Layouts laid out from the same base the other way, which touch the given one at the base. */
export function acrossBase(model: LayoutModel, id: string, nestings: Nesting[]): string[] {
  const own = model.layouts[id];
  const nested = new Set(nestings.map((nesting) => nesting.child));
  const direction = (layout: Layout) => layout.direction ?? "forward";
  return Object.entries(model.layouts)
    .filter(([other, layout]) => layout.base === own.base && direction(layout) !== direction(own) && !nested.has(other))
    .map(([other]) => other);
}
