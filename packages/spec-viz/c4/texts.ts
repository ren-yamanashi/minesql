import type { C4Model, C4View } from "./types.ts";

/**
 * The texts of a view's page: the hover description of each element the view includes, keyed by its fqn, and the
 * title of each relation the view draws, keyed by its id. An empty text draws nothing.
 */
export interface PageTexts {
  elements: Record<string, string>;
  relations: Record<string, string>;
  /** The texts of the page's byte tables (see site/layouts.ts), keyed by the table's id. */
  layouts?: Record<string, TableTexts>;
  /** Why each byte table of the page that cannot be drawn is not drawn, keyed by the table's id. */
  undrawn?: Record<string, string>;
  /** The title of each flowchart of the page's 処理の流れ (see site/flows.ts), keyed by its id; empty shows none. */
  flows?: Record<string, string>;
  /** The title of each sequence diagram of the page's 処理の流れ (see site/sequences.ts), keyed by its id; empty shows none. */
  sequences?: Record<string, string>;
}

/**
 * The texts of a byte table: its title, the meaning of each field keyed by the field's name, and the fields that open
 * another table of the page (the table's id) besides the ones the specification's text points at.
 */
export interface TableTexts {
  title: string;
  fields: Record<string, string>;
  opens?: Record<string, string>;
}

/** The texts each view shows as generated from the specification, keyed by the view's id. */
export function generatedTexts(model: C4Model): Record<string, PageTexts> {
  const elements = new Map(model.elements.map((element) => [element.fqn, element]));
  return Object.fromEntries(
    model.views.map((view) => [
      view.id,
      {
        elements: Object.fromEntries(
          view.include.map((entry) => [entry.fqn, entry.description ?? elements.get(entry.fqn)?.description ?? ""]),
        ),
        relations: Object.fromEntries(relationsOf(model, view).map((relation) => [relation.id, relation.title ?? ""])),
      },
    ]),
  );
}

/**
 * The model drawn with the texts of each view's page instead of the specification's. Throws, listing every mismatch,
 * when a page lacks a text for an element or relation of its view, or has one for an element or relation its view
 * does not have.
 */
export function applyTexts(model: C4Model, texts: Record<string, PageTexts>): C4Model {
  const errors = textErrors(model, texts);
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  const titles = new Map(
    model.views.flatMap((view) =>
      relationsOf(model, view).map((relation) => [relation, texts[view.id]?.relations[relation.id] ?? ""] as const),
    ),
  );
  return {
    ...model,
    elements: model.elements.map(({ description: _description, ...element }) => element),
    relations: model.relations.map((relation) => {
      const { title: _title, ...untitled } = relation;
      const title = titles.get(relation) ?? "";
      return title === "" ? untitled : { ...untitled, title };
    }),
    views: model.views.map((view) => ({
      ...view,
      include: view.include.map(({ description: _description, ...entry }) => {
        const description = texts[view.id]?.elements[entry.fqn] ?? "";
        return description === "" ? entry : { ...entry, description };
      }),
    })),
  };
}

function textErrors(model: C4Model, texts: Record<string, PageTexts>): string[] {
  const viewIds = new Set(model.views.map((view) => view.id));
  const unknownPages = Object.keys(texts)
    .filter((id) => !viewIds.has(id))
    .map((id) => `${id}: no view of the specification has this page`);
  return [
    ...unknownPages,
    ...model.views.flatMap((view) => {
      const page = texts[view.id];
      if (!page) return [`${view.id}: no texts for the view`];
      return [
        ...mismatches(
          `${view.id} elements`,
          Object.keys(page.elements),
          view.include.map((entry) => entry.fqn),
        ),
        ...mismatches(
          `${view.id} relations`,
          Object.keys(page.relations),
          relationsOf(model, view).map((relation) => relation.id),
        ),
      ];
    }),
  ];
}

function mismatches(where: string, written: string[], drawn: string[]): string[] {
  return [
    ...drawn.filter((id) => !written.includes(id)).map((id) => `${where}: no text for ${id}`),
    ...written.filter((id) => !drawn.includes(id)).map((id) => `${where}: ${id} is not in the specification`),
  ];
}

function relationsOf(model: C4Model, view: C4View) {
  return model.relations.filter((relation) => relation.tag === view.tag);
}
