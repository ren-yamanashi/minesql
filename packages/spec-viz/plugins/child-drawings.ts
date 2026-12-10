import type { PageTexts } from "../c4/texts.ts";
import { unshownDocuments } from "../extract/coverage-sections.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { withSubsections } from "../extract/section-lines.ts";
import type { ChildPage } from "../site/children.ts";
import { documentOf, type ModelPlace, type PageScope } from "./page-scopes.ts";
import { modelPlace, type SectionIndex } from "./section-index.ts";

/**
 * A page that draws drawings of other pages in their place (`drawings`): a child page names them in `children` of the
 * page above, and a page no `children` make (a module's page) in its own texts.
 */
export interface DrawingTaker {
  id: string;
  drawings?: string[];
}

/**
 * A drawing of another page a page draws in its place (`drawings`), with the section it is placed in, where it goes
 * when it is a model of models/, and the sections the page draws it from (`from`: a model's `from`, else its section).
 */
export interface TakenDrawing {
  id: string;
  section: string;
  place?: ModelPlace;
  from: string[];
}

/** The keys of the texts that name a drawing by its id: a diagram, a table or a section of the specification, or a model. */
export const drawingKeys = [
  "flows",
  "sequences",
  "states",
  "choices",
  "intervals",
  "formulas",
  "compare",
  "bands",
  "matrices",
  "trees",
  "classes",
  "links",
  "ranges",
  "timelines",
  "scenarios",
  "syntax",
] as const;

/**
 * The kinds of drawing the texts name by an id, after which `drawings` may write the kind (`<section id> formulas`) to
 * take that drawing only: two drawings of a section can have one id (a sequence diagram and the formulas of its items).
 */
const kinds: readonly string[] = [...drawingKeys, "prose", "tables"];

/** An id of `drawings` without the kind written after it (`<section id> formulas`), and the kind. */
export function withoutKind(id: string): { id: string; kind?: string } {
  const at = id.lastIndexOf(" ");
  const kind = id.slice(at + 1);
  return at !== -1 && kinds.includes(kind) ? { id: id.slice(0, at), kind } : { id };
}

/**
 * The sections the drawing of the specification an id names may be in: the section of the id read as `<section id>`,
 * `<section id> 2` or `<section id> table`.
 */
export const idSections = (id: string): string[] => [id, id.replace(/ \d+$/, ""), id.replace(/ table( \d+)?$/, "")];

/**
 * The pages that take drawings of other pages (see DrawingTaker): the child pages, and the pages whose own texts name
 * `drawings` that no `children` make. Lists a child page whose own texts name them.
 */
export function drawingTakers(
  children: ChildPage[],
  texts: Record<string, PageTexts>,
): { takers: DrawingTaker[]; errors: string[] } {
  const ids = new Set(children.map((child) => child.id));
  const own = Object.entries(texts).flatMap(([id, { drawings }]) =>
    drawings && !ids.has(id) ? [{ id, drawings }] : [],
  );
  const errors = children
    .filter((child) => texts[child.id]?.drawings)
    .map((child) => `${child.id} drawings: a child page's drawings are named in children of the page above`);
  return { takers: [...children, ...own], errors };
}

/**
 * The drawings each page takes (`drawings`), keyed by the page's texts, each with the section it is placed in: a model
 * of models/ (by its file) at the first section of its `from`, a byte table the page's `bands` places in a section in
 * that section, and a drawing the texts key by an id of the specification (a section, or a table or a diagram in it:
 * the section's id, with ` table` or a number after it, and the kind of the drawing after that when it is given) in
 * that section. Lists the ids that name none of these, a drawing of a document the site does not show (see
 * unshownDocuments), and a byte table of the specification otherwise named (`tables` moves it with its section).
 */
export function takenDrawings(
  takers: DrawingTaker[],
  models: ModelDiagram[],
  index: SectionIndex,
  texts: Record<string, PageTexts>,
): { taken: Map<string, TakenDrawing[]>; errors: string[] } {
  const errors: string[] = [];
  const sectionOf = (taker: DrawingTaker, id: string): Omit<TakenDrawing, "id"> | { error: string } => {
    const model = models.find((one) => one.id === id);
    if (model) {
      const place = modelPlace(model, index);
      return { section: place.section, place, from: model.from };
    }
    const band = texts[taker.id]?.bands?.[id];
    if (band !== undefined && typeof band !== "string") return { section: band.in, from: [band.in] };
    const { id: drawing } = withoutKind(id);
    const document = documentOf(drawing);
    if (unshownDocuments.has(document)) return { error: `${document} is a document the site does not show` };
    if (index.hasTable(drawing)) return { error: `${id} is a byte table, which tables moves with its section` };
    const headings = index.headings(document).map((heading) => heading.id);
    const found = idSections(drawing).find((one) => headings.includes(one));
    return found === undefined
      ? { error: `${id} is neither a model of models/ nor a drawing of the specification` }
      : { section: found, from: [found] };
  };
  const taken = new Map(
    takers.flatMap((taker): [string, TakenDrawing[]][] => {
      const found = (taker.drawings ?? []).flatMap((id) => {
        const place = sectionOf(taker, id);
        if ("section" in place) return [{ id, ...place }];
        errors.push(`${taker.id} drawings: ${place.error}`);
        return [];
      });
      return found.length > 0 ? [[taker.id, found]] : [];
    }),
  );
  return { taken, errors };
}

/**
 * The sections the drawings each page takes are drawn from, keyed by the page and by the id its texts key the notes
 * below a drawing by: a drawing of `drawings` (see takenDrawings) by its id without the kind written after it, and a
 * model of models/ the notes of a page of byte tables name, which the page draws with the byte tables of `tables`, by
 * its file.
 */
export function takenSources(
  taken: Map<string, TakenDrawing[]>,
  children: ChildPage[],
  texts: Record<string, PageTexts>,
  models: ModelDiagram[],
): Map<string, Record<string, string[]>> {
  const bytes = new Set(children.flatMap((child) => (child.tables ? [child.id] : [])));
  return new Map(
    [...new Set([...taken.keys(), ...bytes])].map((page) => {
      const moved = bytes.has(page) ? models.filter((model) => texts[page]?.notes?.[model.id] !== undefined) : [];
      const sources: Record<string, string[]> = {};
      for (const { id, from } of [
        ...moved.map((model) => ({ id: model.id, from: model.from })),
        ...(taken.get(page) ?? []).map((drawing) => ({ id: withoutKind(drawing.id).id, from: drawing.from })),
      ]) {
        sources[id] = [...new Set([...(sources[id] ?? []), ...from])];
      }
      return [page, sources];
    }),
  );
}

/**
 * The page that draws the drawing of its own before any page takes a drawing (`scopes`): the page that draws a model or
 * a diagram (as its main flow, a page above draws one of a page below), else the page that shows the drawing's section.
 */
export function sourceOf(scopes: PageScope[], { id, section, place }: TakenDrawing): PageScope | undefined {
  const { id: bare, kind = "flows" } = withoutKind(id);
  const diagram = ["flows", "sequences", "states"].includes(kind);
  return scopes.find((one) => (place ? one.drawsModel(place) : diagram ? one.draws(bare, section) : one.owns(section)));
}

/**
 * The scopes with the drawings the pages take (see takenDrawings) moved from the page that draws each of its own (see
 * sourceOf) to the page that takes it, which draws from the sections they are drawn from (`from`) and reads their
 * documents. A drawing taken with its kind (see withoutKind) leaves the other drawings of its id on the page it is taken
 * from.
 */
export function withTakenDrawings(scopes: PageScope[], taken: Map<string, TakenDrawing[]>): PageScope[] {
  const moves = [...taken].flatMap(([page, drawings]) =>
    drawings.map((drawing) => ({ page, id: drawing.id, from: sourceOf(scopes, drawing)?.id })),
  );
  return scopes.map((scope) => {
    const own = taken.get(scope.id) ?? [];
    const away = new Set(moves.filter((move) => move.from === scope.id && move.page !== scope.id).map(({ id }) => id));
    if (own.length === 0 && away.size === 0) return scope;
    const ids = new Set(own.map((drawing) => drawing.id));
    const has = (set: Set<string>, drawing: string, kind: string | undefined) =>
      set.has(drawing) || (kind !== undefined && set.has(`${drawing} ${kind}`));
    const sections = new Set(own.flatMap((drawing) => drawing.from));
    const documents = [...new Set([...sections].map(documentOf))];
    return {
      ...scope,
      shows: (document) => scope.shows(document) || documents.includes(document),
      drawsFrom: (section) => scope.drawsFrom(section) || sections.has(section),
      draws: (drawing, section, kind) =>
        has(ids, drawing, kind) || (!has(away, drawing, kind) && scope.draws(drawing, section, kind)),
      drawsModel: (place) => ids.has(place.model) || (!away.has(place.model) && scope.drawsModel(place)),
      children: [...new Set([...scope.children, ...documents])],
    };
  });
}

/**
 * The sections of `tables` of the child pages (as their texts name them) in which neither the specification nor
 * models/ has a byte table, with the sections under them: such a page would draw nothing. A band of models/ goes with
 * the byte tables of the specification its rows draw (see modelPlace), which those sections hold.
 */
export function emptyTablesErrors(
  children: ChildPage[],
  texts: Record<string, PageTexts>,
  models: ModelDiagram[],
  index: SectionIndex,
): string[] {
  const placed = models.map((model) => modelPlace(model, index)).filter((place) => place.byteTable);
  return children.flatMap((child) => {
    const named = texts[child.parent]?.children?.[child.id.slice(child.parent.length + 1)]?.tables ?? [];
    return named.flatMap((id) => {
      const held = withSubsections(index.headings(documentOf(id)), id);
      const found = held.some(
        (section) => index.holdsTable(section) || placed.some((place) => place.section === section),
      );
      return found ? [] : [`${child.id} tables: ${id} has no byte table`];
    });
  });
}
