import type { PageTexts } from "../c4/texts.ts";
import { mainFlowIds } from "../c4/texts-yaml-views.ts";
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
const drawingKeys = [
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
function withoutKind(id: string): { id: string; kind?: string } {
  const at = id.lastIndexOf(" ");
  const kind = id.slice(at + 1);
  return at !== -1 && kinds.includes(kind) ? { id: id.slice(0, at), kind } : { id };
}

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
    const ids = [drawing, drawing.replace(/ \d+$/, ""), drawing.replace(/ table( \d+)?$/, "")];
    const found = ids.find((one) => headings.includes(one));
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
 * The page that draws the drawing of its own before any page takes a drawing (`scopes`): the page that draws a model or
 * a diagram (as its main flow, a page above draws one of a page below), else the page that shows the drawing's section.
 */
export function sourceOf(scopes: PageScope[], { id, section, place }: TakenDrawing): PageScope | undefined {
  const { id: bare, kind = "flows" } = withoutKind(id);
  const diagram = ["flows", "sequences", "states"].includes(kind);
  return scopes.find((one) => (place ? one.drawsModel(place) : diagram ? one.draws(bare, section) : one.owns(section)));
}

/**
 * The mismatches of the drawings the pages take (see takenDrawings), against the scopes of the pages before any takes
 * a drawing (`scopes`, see sourceOf): a page that draws no drawings of other pages (one without a scope), a drawing no
 * page draws of its own or the page itself draws, one the page's texts do not name (a drawing of the specification is
 * drawn with its texts; a class diagram of a relation, keyed with its relation in `relationClasses`, with the
 * relation's texts and only on the pages of that relation), one two pages take (both with one kind, or one of them
 * with none), one the texts of the page that draws it still name, one a part of a relation's texts draws (but such a
 * class diagram on a page of its relation), and a section as written (`prose`), which would be shown by two pages.
 */
export function takenErrors(
  taken: Map<string, TakenDrawing[]>,
  scopes: PageScope[],
  texts: Record<string, PageTexts>,
  relationClasses: ReadonlyMap<string, string> = new Map(),
): string[] {
  const seen = new Map<string, [string, string | undefined][]>();
  return [...taken].flatMap(([page, drawings]) => {
    const scope = scopes.find((one) => one.id === page);
    if (!scope) return [`${page} drawings: the page draws no drawings of other pages`];
    const own = textsDrawings(texts[page]);
    return drawings.flatMap((drawing) => {
      const { id, place } = drawing;
      const { id: bare, kind } = withoutKind(id);
      const twice = (seen.get(bare) ?? []).some(([by, other]) => other === kind || (by !== page && !(other && kind)));
      seen.set(bare, [...(seen.get(bare) ?? []), [page, kind]]);
      const source = sourceOf(scopes, drawing);
      const ownClass = relationClasses.get(id) === scope.module.slug;
      const named = place || own.has(id) || ownClass;
      // A section as written is the section itself, which the page that shows it goes on showing.
      const prose = (kind ?? "prose") === "prose" && (texts[page]?.prose ?? []).includes(bare);
      return [
        ...(source ? [] : [`${page} drawings: ${id} is not a drawing of any page`]),
        ...(source?.id === page ? [`${page} drawings: ${id} is a drawing of the page itself`] : []),
        ...(named ? [] : [`${page} drawings: the page's texts name no drawing ${id}`]),
        ...(twice ? [`${page} drawings: ${id} is taken by another page`] : []),
        ...(source && source.id !== page && textsDrawings(texts[source.id]).has(id)
          ? [`${source.id}: the texts name ${id}, which ${page} draws`]
          : []),
        ...(source?.held?.has(bare) && !ownClass ? [`${page} drawings: ${id} is drawn by a part of a relation`] : []),
        ...(source && source.id !== page && prose
          ? [`${page} drawings: ${id} shows the section as written, which ${source.id} shows`]
          : []),
      ];
    });
  });
}

/** The ids of the drawings the texts name, each also with its kind after it (see withoutKind), and of the main flow. */
function textsDrawings(texts: PageTexts | undefined): Set<string> {
  const named: [string, string[]][] = [
    ...drawingKeys.map((key): [string, string[]] => [key, Object.keys(texts?.[key] ?? {})]),
    ["prose", texts?.prose ?? []],
    ["tables", Object.values(texts?.tables ?? {}).flat()],
  ];
  const main = texts?.mainFlow ? mainFlowIds(texts.mainFlow) : [];
  return new Set([...named.flatMap(([kind, ids]) => ids.flatMap((id) => [id, `${id} ${kind}`])), ...main]);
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
