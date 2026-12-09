import type { PageTexts } from "../c4/texts.ts";
import { mainFlowIds } from "../c4/texts-yaml-views.ts";
import { drawingKeys, idSections, sourceOf, type TakenDrawing, withoutKind } from "./child-drawings.ts";
import type { PageScope } from "./page-scopes.ts";

/**
 * The mismatches of the drawings the pages take (see takenDrawings), against the scopes of the pages before any takes
 * a drawing (`scopes`, see sourceOf): a page that draws no drawings of other pages (one without a scope), a drawing no
 * page draws of its own or the page itself draws, one the page's texts do not name (a drawing of the specification is
 * drawn with its texts; a class diagram of a relation, keyed with its relation in `relationClasses`, with the
 * relation's texts and only on the pages of that relation), one two pages take (both with one kind, or one of them
 * with none), one the texts of the page that draws it still name, one a part of a relation's texts draws (but such a
 * class diagram on a page of its relation), a section as written (`prose`), which would be shown by two pages, and a
 * drawing the page's texts name that the page does not take but draws by those it takes (see untakenErrors).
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
    const errors = drawings.flatMap((drawing) => {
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
    return [...errors, ...untakenErrors(page, scope, drawings, scopes, texts[page])];
  });
}

/**
 * The drawings the page's texts name by an id with a key other than a diagram's (`flows`, `sequences`, `states`) that
 * the page does not take (by the id, or by the id with the key after it), though their section (the section of the id,
 * or the section a band places a byte table of another page in, its `in`) is one another page shows and the page draws
 * from only by the drawings it takes (their `from`): the page would draw them as the page that shows the section does.
 */
function untakenErrors(
  page: string,
  scope: PageScope,
  drawings: TakenDrawing[],
  scopes: PageScope[],
  texts: PageTexts | undefined,
): string[] {
  const from = new Set(drawings.flatMap((drawing) => drawing.from));
  const ids = new Set(drawings.map((drawing) => drawing.id));
  const placed = (key: string, id: string) => {
    const band = key === "bands" ? texts?.bands?.[id] : undefined;
    return band === undefined || typeof band === "string" ? [] : [band.in];
  };
  return namedDrawings(texts)
    .filter(([key]) => !["flows", "sequences", "states"].includes(key))
    .flatMap(([key, named]) =>
      named.flatMap((id) => {
        if (ids.has(id) || ids.has(`${id} ${key}`)) return [];
        const sections = [...idSections(id), ...placed(key, id)];
        const section = sections.find((one) => from.has(one) && !scope.drawsFrom(one));
        const source = section === undefined ? undefined : scopes.find((one) => one.owns(section));
        return source ? [`${page} ${key}: ${id} is drawn by ${source.id}, which the page does not take`] : [];
      }),
    );
}

/** The ids of the drawings the texts name, each with the key of the texts that names it. */
function namedDrawings(texts: PageTexts | undefined): [string, string[]][] {
  return [
    ...drawingKeys.map((key): [string, string[]] => [key, Object.keys(texts?.[key] ?? {})]),
    ["prose", texts?.prose ?? []],
    ["tables", Object.values(texts?.tables ?? {}).flat()],
  ];
}

/** The ids of the drawings the texts name, each also with its kind after it (see withoutKind), and of the main flow. */
function textsDrawings(texts: PageTexts | undefined): Set<string> {
  const main = texts?.mainFlow ? mainFlowIds(texts.mainFlow) : [];
  const named = namedDrawings(texts).flatMap(([kind, ids]) => ids.flatMap((id) => [id, `${id} ${kind}`]));
  return new Set([...named, ...main]);
}
