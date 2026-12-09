import type { PageTexts } from "../c4/texts.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { withSubsections } from "../extract/section-lines.ts";
import type { ChildPage } from "../site/children.ts";
import { documentOf, type ModelPlace, type PageScope } from "./page-scopes.ts";
import { modelPlace, type SectionIndex } from "./section-index.ts";

/**
 * A drawing of the page above a child page draws in its place (`drawings`), with the section it is placed in, and
 * where it goes when it is a model of models/.
 */
export interface TakenDrawing {
  id: string;
  section: string;
  place?: ModelPlace;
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
 * The drawings each child page takes (`drawings`), keyed by the page's texts, each with the section it is placed in: a
 * model of models/ (by its file) at the first section of its `from`, a byte table the page's `bands` places in a
 * section in that section, and a drawing the texts key by an id of the specification (a section, or a table or a diagram
 * in it: the section's id, with ` table` or a number after it, and the kind of the drawing after that when it is given)
 * in that section. Lists the ids that name none of these, and a byte table of the specification otherwise named
 * (`tables` moves it with its section).
 */
export function takenDrawings(
  children: ChildPage[],
  models: ModelDiagram[],
  index: SectionIndex,
  texts: Record<string, PageTexts>,
): { taken: Map<string, TakenDrawing[]>; errors: string[] } {
  const errors: string[] = [];
  const sectionOf = (child: ChildPage, id: string): Omit<TakenDrawing, "id"> | { error: string } => {
    const model = models.find((one) => one.id === id);
    if (model) {
      const place = modelPlace(model, index);
      return { section: place.section, place };
    }
    const band = texts[child.id]?.bands?.[id];
    if (band !== undefined && typeof band !== "string") return { section: band.in };
    const { id: drawing } = withoutKind(id);
    if (index.hasTable(drawing)) return { error: `${id} is a byte table, which tables moves with its section` };
    const headings = index.headings(documentOf(drawing)).map((heading) => heading.id);
    const ids = [drawing, drawing.replace(/ \d+$/, ""), drawing.replace(/ table( \d+)?$/, "")];
    const found = ids.find((one) => headings.includes(one));
    return found === undefined
      ? { error: `${id} is neither a model of models/ nor a drawing of the specification` }
      : { section: found };
  };
  const taken = new Map(
    children.flatMap((child): [string, TakenDrawing[]][] => {
      const found = (child.drawings ?? []).flatMap((id) => {
        const place = sectionOf(child, id);
        if ("section" in place) return [{ id, ...place }];
        errors.push(`${child.id} drawings: ${place.error}`);
        return [];
      });
      return found.length > 0 ? [[child.id, found]] : [];
    }),
  );
  return { taken, errors };
}

/**
 * The mismatches of the drawings the child pages take (see takenDrawings), against the scopes of the pages before any
 * takes a drawing (`scopes`): a drawing the page above does not draw of its own (a model it does not draw, or another
 * drawing of a section it does not draw from), one the page's texts do not name (a drawing of the specification is
 * drawn with its texts), one two pages take, and one the texts of the page above still name.
 */
export function takenErrors(
  children: ChildPage[],
  taken: Map<string, TakenDrawing[]>,
  scopes: PageScope[],
  texts: Record<string, PageTexts>,
): string[] {
  const seen = new Set<string>();
  return children.flatMap((child) => {
    const above = scopes.find((scope) => scope.id === child.parent);
    const named = textsDrawings(texts[child.parent]);
    const own = textsDrawings(texts[child.id]);
    return (taken.get(child.id) ?? []).flatMap(({ id, section, place }) => {
      const twice = seen.has(id);
      seen.add(id);
      const drawn = place ? above?.drawsModel(place) : above?.drawsFrom(section);
      return [
        ...(drawn ? [] : [`${child.id} drawings: ${id} is not a drawing of the page above`]),
        ...(place || own.has(id) ? [] : [`${child.id} drawings: the page's texts name no drawing ${id}`]),
        ...(twice ? [`${child.id} drawings: ${id} is taken by another page`] : []),
        ...(named.has(id) ? [`${child.parent}: the texts name ${id}, which the page below ${child.id} draws`] : []),
      ];
    });
  });
}

/** The ids of the drawings the texts name, each also with its kind after it (see withoutKind). */
function textsDrawings(texts: PageTexts | undefined): Set<string> {
  const named: [string, string[]][] = [
    ...drawingKeys.map((key): [string, string[]] => [key, Object.keys(texts?.[key] ?? {})]),
    ["prose", texts?.prose ?? []],
    ["tables", Object.values(texts?.tables ?? {}).flat()],
  ];
  return new Set(named.flatMap(([kind, ids]) => ids.flatMap((id) => [id, `${id} ${kind}`])));
}

/**
 * The scopes with the drawings the child pages take (see takenDrawings) moved from the page above to the child page,
 * which draws from their sections and reads their documents. A drawing taken with its kind (see withoutKind) leaves the
 * other drawings of its id on the page above.
 */
export function withTakenDrawings(
  scopes: PageScope[],
  children: ChildPage[],
  taken: Map<string, TakenDrawing[]>,
): PageScope[] {
  return scopes.map((scope) => {
    const own = taken.get(scope.id) ?? [];
    const below = new Set(
      children.filter((child) => child.parent === scope.id).flatMap((child) => taken.get(child.id) ?? []),
    );
    if (own.length === 0 && below.size === 0) return scope;
    const ids = new Set(own.map((drawing) => drawing.id));
    const away = new Set([...below].map((drawing) => drawing.id));
    const has = (set: Set<string>, drawing: string, kind: string | undefined) =>
      set.has(drawing) || (kind !== undefined && set.has(`${drawing} ${kind}`));
    const sections = new Set(own.map((drawing) => drawing.section));
    const documents = [...sections].map(documentOf);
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
