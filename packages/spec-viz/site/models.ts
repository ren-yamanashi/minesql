import { moreViewId } from "../c4/module-view.ts";
import type { ClassTexts } from "../c4/texts-yaml-drawings.ts";
import type { C4View } from "../c4/types.ts";
import { itemStartingWith, sectionItems, type SpecSections } from "../extract/coverage-sections.ts";
import { oneStarting } from "../extract/first-words.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { type SectionPart, sectionParts } from "../extract/section-parts.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { PageNote } from "./flows.ts";
import { findSection } from "./section-coverage.ts";

/**
 * How a class is filled, like the element of the page's diagrams it stands for: the module's color (`accent`), the
 * module's color as thick as a box nested `depth` deep in the module's boundary (`layer`), or the faded color of
 * another module (`faded`, a LikeC4 color name).
 */
export type ClassTone = { kind: "accent" } | { kind: "layer"; depth: number } | { kind: "faded"; color: string };

export interface PageClass {
  name: string;
  tone: ClassTone;
  /** The items of the class's section the drawings do not show (Markdown), shown on hover and focus. */
  description: string[];
}

/** A class diagram of models/ as the page draws it, below the diagram of the parts of the document it is drawn from. */
export interface PageClassDiagram {
  id: string;
  title: string;
  source: string;
  /** The view of the diagram it is drawn below. */
  after: string;
  classes: PageClass[];
  /** The items of the specification shown below the diagram (see diagramNotes). */
  notes?: PageNote[];
}

/**
 * The class diagrams of models/ the page draws (`models`: the module's, and those it takes from other pages), drawn as
 * the page's texts say. Throws, listing every mismatch: a diagram without texts or texts without a diagram, a class
 * without an element or an element of no class, an element the page's diagrams do not draw (on a page that draws no
 * diagram of the parts, an element that is not among the model's `elements`), a described section the diagram is not
 * drawn from, words of `read` that do not name one item, and a diagram whose first section is in a document without a
 * diagram of its parts. A page that draws no diagram of the parts (`views` is empty) draws its class diagrams at its top,
 * after its own view id `page`, each class in the page's color.
 */
export function pageClassDiagrams(
  models: (ModelDiagram & { classes: string[] })[],
  texts: Record<string, ClassTexts> | undefined,
  module: ModuleSpec,
  views: C4View[],
  spec: SpecSections,
  page: string = module.slug,
  elements?: ReadonlySet<string>,
): PageClassDiagram[] {
  const where = `${module.slug} classes`;
  const own = models.filter((model) => model.kind === "classDiagram");
  const errors = Object.keys(texts ?? {})
    .filter((id) => !own.some((model) => model.id === id))
    .map((id) => `${where}: ${id} is not a class diagram of models/ the page draws`);
  const drawn = own.flatMap((model) => {
    const own = texts?.[model.id];
    if (!own) {
      errors.push(`${where}: no texts for ${model.id}`);
      return [];
    }
    const at = `${where} ${model.id}`;
    const found = classErrors(model, own, views, spec, elements);
    errors.push(...found.errors.map((error) => `${at}: ${error}`));
    const after = views.length === 0 ? page : viewAfter(model, module, views);
    if (after === undefined) errors.push(`${at}: the document of ${model.from[0] ?? ""} has no diagram of its parts`);
    return found.classes && after !== undefined
      ? [{ id: model.id, title: own.title, source: model.source, after, classes: found.classes }]
      : [];
  });
  if (errors.length > 0) throw new Error(`the texts do not match the models:\n${errors.join("\n")}`);
  return drawn;
}

function classErrors(
  model: ModelDiagram & { classes: string[] },
  texts: ClassTexts,
  views: C4View[],
  spec: SpecSections,
  elements?: ReadonlySet<string>,
): { errors: string[]; classes?: PageClass[] } {
  const named = (keys: string[], what: string) =>
    keys.filter((name) => !model.classes.includes(name)).map((name) => `${what}: ${name} is not a class`);
  const tones = new Map(model.classes.map((name) => [name, tone(texts.elements[name], views)]));
  const sections = Object.entries(texts.described).map(([name, id]) => ({ name, id, found: findSection(spec, id) }));
  const read = classReadItems(texts, spec);
  const unknown = (fqn: string) => views.length === 0 && elements !== undefined && !elements.has(fqn);
  const errors = [
    ...named(Object.keys(texts.elements), "elements"),
    ...named(Object.keys(texts.described), "described"),
    ...model.classes.filter((name) => !texts.elements[name]).map((name) => `elements: no element for ${name}`),
    ...[...tones]
      .filter(([name, found]) => texts.elements[name] && !found && views.length > 0)
      .map(([name]) => `elements: ${texts.elements[name] ?? ""} is not drawn on the page`),
    ...Object.values(texts.elements)
      .filter(unknown)
      .map((fqn) => `elements: ${fqn} is not an element of the model`),
    ...sections
      .filter(({ id, found }) => !found || !model.from.includes(id))
      .map(({ id }) => `described: ${id} is not a section the diagram is drawn from`),
    ...texts.read
      .filter((_, index) => read[index] === undefined)
      .map((words) => `read: no one item starts with ${words}`),
  ];
  if (errors.length > 0) return { errors };
  const classes = model.classes.map((name) => {
    const section = sections.find((candidate) => candidate.name === name)?.found;
    const description = section ? sectionItems(section.nodes).filter((item) => !read.includes(item)) : [];
    return { name, tone: tones.get(name) ?? { kind: "accent" as const }, description };
  });
  return { errors, classes };
}

/**
 * The items of the described sections the class diagram shows, which no class has as its description: the one item
 * each word of `read` starts, undefined for a word that starts no one item.
 */
export function classReadItems(texts: ClassTexts, spec: SpecSections): (string | undefined)[] {
  const items = Object.values(texts.described).flatMap((id) => sectionItems(findSection(spec, id)?.nodes ?? []));
  return texts.read.map((words) => itemStartingWith(items, words));
}

/**
 * How the element is drawn in the first of the page's views that includes it, but in the module's color when that view
 * draws the inside of the element (`of`); undefined when no view includes it.
 */
export function tone(fqn: string | undefined, views: C4View[]): ClassTone | undefined {
  for (const view of views) {
    const entry = view.include.find((included) => included.fqn === fqn);
    if (!entry || fqn === undefined) continue;
    if (entry.faded) return { kind: "faded", color: entry.faded };
    if (view.of === fqn) return { kind: "accent" };
    const fqns = view.include.map((included) => included.fqn);
    if (!fqns.some((other) => other.startsWith(`${fqn}.`))) return { kind: "accent" };
    return { kind: "layer", depth: fqns.filter((other) => fqn.startsWith(`${other}.`)).length + 1 };
  }
  return undefined;
}

/** The class diagrams with the notes keyed by their ids below them (see diagramNotes), and the notes of the others. */
export function withClassNotes(
  classes: PageClassDiagram[],
  notes: Record<string, PageNote[]>,
): { classes: PageClassDiagram[]; notes: Record<string, PageNote[]> } {
  const ids = new Set(classes.map((diagram) => diagram.id));
  return {
    classes: classes.map((diagram) => {
      const own = notes[diagram.id];
      return own ? { ...diagram, notes: own } : diagram;
    }),
    notes: Object.fromEntries(Object.entries(notes).filter(([id]) => !ids.has(id))),
  };
}

/**
 * The view drawn from the document of the model's first section: the module's first diagram or a further one; on a
 * page that draws neither (the page of an element, see site/children.ts), the page's first view.
 */
function viewAfter(model: ModelDiagram, module: ModuleSpec, views: C4View[]): string | undefined {
  const document = model.from[0]?.split("#")[0];
  const index = (module.moreFlowcharts ?? []).findIndex((more) => more.document === document);
  const drawn =
    document === module.sources[0] && module.flowchart
      ? module.slug
      : index === -1
        ? undefined
        : moreViewId(module.slug, index);
  return drawn === undefined || views.length === 0 || views.some((view) => view.id === drawn) ? drawn : views[0]?.id;
}

/**
 * The items and paragraphs shown below each diagram the texts' `notes` name, keyed by the diagram's id: those of the
 * sections it is drawn from (`sources`, a model's `from`, or the section a diagram of the specification is in, with
 * the other sections of any document `notesFrom` names) that start with the words, each nested item below the last of
 * them it is nested deeper than. Throws when a diagram is drawn from no section, words name no one item, or `notesFrom`
 * names a diagram without notes, a diagram not of the specification, or a section the specification does not have.
 * Whether the page draws the diagram is checked with its coverage (see page-coverage.ts).
 */
export function diagramNotes(
  notes: Record<string, string[]> | undefined,
  models: ModelDiagram[],
  spec: SpecSections,
  where: string,
  sources: Record<string, string[]> = {},
  notesFrom: Record<string, string[]> = {},
): Record<string, PageNote[]> {
  const errors = Object.keys(notesFrom)
    .filter((id) => !notes?.[id])
    .map((id) => `${where} notesFrom: ${id} has no notes`);
  const shown = Object.entries(notes ?? {}).map(([id, words]) => {
    const model = models.find((candidate) => candidate.id === id);
    const own = sources[id] ?? model?.from;
    const from = own ?? [id, id.replace(/ \d+$/, "")].filter((section) => findSection(spec, section));
    if (from.length === 0) errors.push(`${where} notes: ${id} is drawn from no section`);
    const others = notesFrom[id] ?? [];
    errors.push(...otherSectionErrors(others, own ? undefined : from[0], spec, `${where} notesFrom ${id}`));
    const items = [...from.slice(0, own ? undefined : 1), ...others].flatMap((id) => {
      const section = findSection(spec, id);
      if (!section) return [];
      return sectionParts(section).filter((part) => part.kind === "item" || part.kind === "paragraph");
    });
    const found = words.map((first) => oneStarting(items, first, (item) => item.text, false));
    errors.push(
      ...words
        .filter((_, index) => !found[index])
        .map((first) => `${where} notes ${id}: no one item starts with ${first}`),
    );
    return [id, noteTree(found.flatMap((item) => item ?? []))] as const;
  });
  if (errors.length > 0) throw new Error(`the texts do not match the models:\n${errors.join("\n")}`);
  return Object.fromEntries(shown);
}

/**
 * Why the other sections `notesFrom` names for a diagram cannot give its notes: the diagram is not one of the
 * specification (`section`, the section it is in, is undefined), or a section is not one of the specification.
 */
function otherSectionErrors(others: string[], section: string | undefined, spec: SpecSections, at: string): string[] {
  if (others.length === 0) return [];
  if (section === undefined) return [`${at}: not a diagram of the specification (a model names its sections in from)`];
  return others
    .filter((other) => !findSection(spec, other))
    .map((other) => `${at}: ${other} is not a section of the specification`);
}

/** The parts as notes, each nested item under the last of the parts before it that it is nested deeper than. */
export function noteTree(parts: SectionPart[]): PageNote[] {
  const top: PageNote[] = [];
  const open: { depth: number; note: PageNote }[] = [];
  for (const part of parts) {
    const depth = part.depth ?? 0;
    while ((open.at(-1)?.depth ?? -1) >= depth) open.pop();
    const note: PageNote = { text: part.text, children: [] };
    (open.at(-1)?.note.children ?? top).push(note);
    open.push({ depth, note });
  }
  return top;
}
