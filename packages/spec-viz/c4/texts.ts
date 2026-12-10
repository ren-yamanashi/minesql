import type { CoverageTexts } from "./texts-yaml-coverage.ts";
import type { ChoiceTexts, ClassTexts, IntervalTexts } from "./texts-yaml-drawings.ts";
import type { AdditionTexts, LiftTexts } from "./texts-yaml-diagrams.ts";
import type { BadgeTexts, BandTexts, ChildTexts, CompareTexts, FormulaTexts, MatrixTexts } from "./texts-yaml-parts.ts";
import type { TreeTexts } from "./texts-yaml-trees.ts";
import type { MainFlowTexts, StateTexts, ViewTexts } from "./texts-yaml-views.ts";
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
  /** The labels of boxes of a flowchart of the specification broken where `\n` is, keyed by its id and the box's id. */
  breaks?: Record<string, Record<string, string>>;
  /** The boxes of a flowchart of the specification drawn faded, keyed by its id (see site/flow-outside.ts). */
  flowOutside?: Record<string, Record<string, string>>;
  /** The title of each sequence diagram of the page's 処理の流れ (see site/sequences.ts), keyed by its id; empty shows none. */
  sequences?: Record<string, string>;
  /** The names a sequence diagram of the specification draws its participants by (see site/participants.ts). */
  participants?: Record<string, Record<string, string>>;
  /** How each state diagram of the page's documents is drawn (see site/state-layout.ts), keyed by its id. */
  states?: Record<string, StateTexts>;
  /** The texts of a view of the page that differ from the page's (a further diagram's), keyed by the view's id. */
  views?: Record<string, ViewTexts>;
  /** What the page wants the reader to understand, shown at the top of the page. */
  purpose?: string;
  /** The ids of the overview's relations the module's diagram also draws (see c4/journey.ts). */
  journey?: string[];
  /** The elements and relations of the text the module's diagram of the parts draws besides (see c4/additions.ts). */
  additions?: AdditionTexts;
  /** The elements whose lines with the parts the page's views draw from the parts' insides (see c4/lifts.ts). */
  lifts?: Record<string, LiftTexts>;
  /** The element of a view (by the view's id) whose box opens the page, or a list of them (see c4/opened-by.ts). */
  openedBy?: Record<string, string | string[]>;
  /** The elements the module's diagrams draw faded, though the model puts them in it (see c4/module-partners.ts). */
  outside?: string[];
  /** The title of an element on the page instead of its title in the model, keyed by its fqn. */
  titles?: Record<string, string>;
  /** The diagram of the page's 処理の流れ drawn first (see site/flows.ts). */
  mainFlow?: MainFlowTexts;
  /** How each class diagram of models/ the page draws is drawn, keyed by its file (`connection/components.md`). */
  classes?: Record<string, ClassTexts>;
  /** The first words of the items of its sections shown below a diagram of models/, keyed by its file. */
  notes?: Record<string, string[]>;
  /** The other sections of its document whose items `notes` names below a diagram of the specification, keyed by its id. */
  notesFrom?: Record<string, string[]>;
  /** The tables the reader picks a row of, keyed by the table's id. */
  choices?: Record<string, ChoiceTexts>;
  /** The ids of the tables shown as written with a box that keeps their rows (see site/spec-tables.ts), keyed by a title. */
  tables?: Record<string, string[]>;
  /** The sections shown as the specification writes them, under their headings (see site/prose.ts). */
  prose?: string[];
  /** The interval diagrams of the page, keyed by the id of the section whose list they draw. */
  intervals?: Record<string, IntervalTexts>;
  /** The title of each drawing of links of models/ the page draws (see site/links.ts), keyed by its file. */
  links?: Record<string, string>;
  /** The title of each model of ranges of models/ the page draws (see site/ranges.ts), keyed by its file. */
  ranges?: Record<string, string>;
  /** The title of each model of flows on one axis of time the page draws (see site/timelines.ts), keyed by its file. */
  timelines?: Record<string, string>;
  /** How each tree of models/ the page draws is drawn, keyed by its file (`prepare/expression.md`). */
  trees?: Record<string, TreeTexts>;
  /** The title of each model of scenarios of models/ (see site/scenarios.ts), keyed by its file; empty shows none. */
  scenarios?: Record<string, string>;
  /** The title of each model of grammar rules of models/ the page draws (see site/syntax.ts), keyed by its file. */
  syntax?: Record<string, string>;
  /** Where the page shows each section of the specification (see site/section-coverage.ts). */
  coverage?: CoverageTexts;
  /** The pages below the page: of a document, of sections or of byte tables, keyed by name (`/<page>/<name>`). */
  children?: Record<string, ChildTexts>;
  /** The drawings of other pages a page no `children` make draws instead (see plugins/child-drawings.ts). */
  drawings?: string[];
  /** The badges the messages of a sequence diagram put on its participants, keyed by the diagram's id. */
  badges?: Record<string, BadgeTexts[]>;
  /** The table (by id, of any page) a message of a sequence diagram opens, keyed by the diagram's id and its text. */
  opens?: Record<string, Record<string, string>>;
  /** The sections whose items are laid in two columns side by side, keyed by the section's id. */
  compare?: Record<string, CompareTexts>;
  /** The tables of models/ drawn as matrices, keyed by the file. */
  matrices?: Record<string, MatrixTexts>;
  /**
   * The bands among the page's diagrams: the title of each band of models/ (a byte table, or a band diagram such as
   * `acl/auth-string-example.md`), keyed by its file, and the byte tables of other pages placed on it, keyed by the id.
   */
  bands?: Record<string, BandTexts>;
  /** The items of sections shown as formulas, keyed by the section's id. */
  formulas?: Record<string, FormulaTexts>;
  /**
   * The drawings the page draws in a section, those placed in it and any other it moves there, in the order it draws
   * them, keyed by the section's id (see plugins/drawing-order.ts).
   */
  order?: Record<string, string[]>;
  /**
   * The links after a drawing of the page to other pages and to the drawings and the byte tables of other pages, keyed
   * by the drawing's id: each a page's path, or the id of a drawing or a byte table (see plugins/page-leads.ts).
   */
  leadsTo?: Record<string, string[]>;
}

export type { StateTexts, ViewTexts } from "./texts-yaml-views.ts";

/**
 * The texts of a byte table: its title, the meaning of each field keyed by the field's name, and the fields that open
 * another table of the page (the table's id) besides the ones the specification's text points at.
 */
export interface TableTexts {
  title: string;
  fields: Record<string, string>;
  opens?: Record<string, string>;
}

/** The texts each page shows as generated from the specification, keyed by the page (see pageOf). */
export function generatedTexts(model: C4Model): Record<string, PageTexts> {
  const elements = new Map(model.elements.map((element) => [element.fqn, element]));
  const pages: Record<string, PageTexts> = {};
  for (const view of model.views) {
    const page = (pages[pageOf(view)] ??= { elements: {}, relations: {} });
    for (const entry of view.include) {
      page.elements[entry.fqn] ??= entry.description ?? elements.get(entry.fqn)?.description ?? "";
    }
    for (const relation of relationsOf(model, view)) page.relations[relation.id] = relation.title ?? "";
  }
  return pages;
}

/**
 * The model drawn with the texts of each view's page instead of the specification's. Throws, listing every mismatch,
 * when a page lacks a text for an element or relation of its views, or has one its views do not have, and when the
 * texts of a page of `viewless` (without a view, or with that of an element drawn with the texts above) name any.
 */
export function applyTexts(model: C4Model, texts: Record<string, PageTexts>, viewless: string[] = []): C4Model {
  const errors = textErrors(model, texts, viewless);
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  const titles = new Map(
    model.views.flatMap((view) =>
      relationsOf(model, view).map(
        (relation) => [relation, texts[pageOf(view)]?.relations[relation.id] ?? ""] as const,
      ),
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
      title: texts[pageOf(view)]?.views?.[view.id]?.title ?? view.title,
      include: view.include.map(({ description: _description, ...entry }) => {
        const page = texts[pageOf(view)];
        const parent = texts[parentPage(pageOf(view)) ?? ""];
        const own = page?.views?.[view.id];
        const description =
          own?.elements?.[entry.fqn] ?? page?.elements[entry.fqn] ?? parent?.elements[entry.fqn] ?? "";
        const title = own?.titles?.[entry.fqn] ?? page?.titles?.[entry.fqn] ?? parent?.titles?.[entry.fqn];
        const titled = title === undefined ? entry : { ...entry, title };
        return description === "" ? titled : { ...titled, description };
      }),
    })),
  };
}

function textErrors(model: C4Model, texts: Record<string, PageTexts>, viewless: string[]): string[] {
  const pageIds = [...new Set(model.views.map(pageOf))];
  const unknownPages = Object.keys(texts)
    .filter((id) => !pageIds.includes(id) && !viewless.includes(id))
    .map((id) => `${id}: no view of the specification has this page`);
  const drawnTexts = viewless.flatMap((id) => {
    const page = texts[id];
    const named = page
      ? [page.elements, page.relations, page.titles ?? {}, page.views ?? {}].flatMap((written) => Object.keys(written))
      : [];
    return named.length > 0
      ? [`${id}: the page draws no diagram of the parts, but its texts name ${named.join(", ")}`]
      : [];
  });
  return [
    ...unknownPages,
    ...drawnTexts,
    ...pageIds.flatMap((id) => {
      const page = texts[id];
      if (!page) return [`${id}: no texts for the page`];
      const views = model.views.filter((view) => pageOf(view) === id);
      const included = [...new Set(views.flatMap((view) => view.include.map((entry) => entry.fqn)))];
      const inherited = Object.keys(texts[parentPage(id) ?? ""]?.elements ?? {});
      return [
        ...mismatches(`${id} elements`, Object.keys(page.elements), included, inherited),
        ...Object.keys(page.titles ?? {})
          .filter((fqn) => !included.includes(fqn))
          .map((fqn) => `${id} titles: ${fqn} is not in the specification`),
        ...Object.entries(page.views ?? {}).flatMap(([viewId, own]) => {
          const view = views.find((candidate) => candidate.id === viewId);
          if (!view) return [`${id} views: ${viewId} is not a view of the page`];
          const fqns = view.include.map((entry) => entry.fqn);
          return [...Object.keys(own.titles ?? {}), ...Object.keys(own.elements ?? {})]
            .filter((fqn) => !fqns.includes(fqn))
            .map((fqn) => `${id} views: ${fqn} is not in ${viewId}`);
        }),
        ...mismatches(
          `${id} relations`,
          Object.keys(page.relations),
          views.flatMap((view) => relationsOf(model, view).map((relation) => relation.id)),
        ),
      ];
    }),
  ];
}

/** The ids drawn without a text written or `inherited`, and the ids written that are not drawn. */
function mismatches(where: string, written: string[], drawn: string[], inherited: string[] = []): string[] {
  return [
    ...drawn
      .filter((id) => !written.includes(id) && !inherited.includes(id))
      .map((id) => `${where}: no text for ${id}`),
    ...written.filter((id) => !drawn.includes(id)).map((id) => `${where}: ${id} is not in the specification`),
  ];
}

/** The page a view is drawn on, whose texts it is drawn with. */
function pageOf(view: C4View): string {
  return view.page ?? view.id;
}

/**
 * The page a child page (`<page>/<name>`) is under, whose texts of the elements and their titles it draws an element
 * with when it has none of its own; undefined for a page that is no child.
 */
export function parentPage(page: string): string | undefined {
  const at = page.indexOf("/");
  return at === -1 ? undefined : page.slice(0, at);
}

function relationsOf(model: C4Model, view: C4View) {
  return model.relations.filter((relation) => relation.tag === view.tag);
}
