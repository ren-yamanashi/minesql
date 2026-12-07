import type { PageTexts } from "../c4/texts.ts";
import { sectionItems, type SpecSections } from "../extract/coverage-sections.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { noteTexts } from "../site/flows.ts";
import { linkLabels } from "../site/links.ts";
import type { SitePage } from "../site/pages.ts";
import { coverageErrors, type DrawingKind, findSection, type PageDrawings } from "../site/section-coverage.ts";
import { treeDescriptions } from "../site/trees.ts";

/** Every drawing and table the page draws with its kind, in the order found: an id twice names two drawings. */
function drawingIds(page: SitePage): [string, DrawingKind][] {
  const groups = [...(page.flows ?? []), ...(page.mainFlow ? [page.mainFlow.group] : [])];
  const of = (found: { id: string }[] | undefined, kind: DrawingKind) =>
    (found ?? []).map((drawing): [string, DrawingKind] => [drawing.id, kind]);
  return [
    [page.viewId, "view"],
    ...of(
      page.moreDiagrams?.map((more) => ({ id: more.viewId })),
      "view",
    ),
    ...groups.flatMap((group) => [
      ...of(group.flows, "flowchart"),
      ...of(group.sequences, "sequenceDiagram"),
      ...of(group.states, "stateDiagram"),
      ...of(group.choices, "table"),
      ...of(group.intervals, "interval"),
      ...of(group.links, "links"),
      ...of(group.ranges, "ranges"),
      ...of(group.trees, "tree"),
      ...of(group.scenarios, "scenario"),
      ...of(group.bands, "band"),
    ]),
    ...of(
      (page.layouts ?? []).flatMap((group) => group.tables),
      "table",
    ),
    ...of(page.classes, "classDiagram"),
  ];
}

/**
 * The texts of the parts of the specification the page shows as they are written: the notes below its drawings, the
 * items above its tables and its bands, the limits of its interval diagrams, the labels of the lines of its drawings of
 * links, the descriptions of the nodes of its trees, its references, and the items of the sections its class diagrams
 * describe (each one a description of a class, or one its diagrams show, see site/models.ts).
 */
function shownTexts(page: SitePage, texts: PageTexts | undefined, spec: SpecSections): Set<string> {
  const groups = [...(page.flows ?? []), ...(page.mainFlow ? [page.mainFlow.group] : [])];
  const described = Object.values(texts?.classes ?? {}).flatMap((own) => Object.values(own.described));
  return new Set([
    ...groups.flatMap((group) => Object.values(group.notes ?? {}).flatMap(noteTexts)),
    ...groups.flatMap((group) => (group.choices ?? []).flatMap((table) => (table.intro ? [table.intro] : []))),
    ...groups.flatMap((group) => (group.bands ?? []).flatMap((band) => noteTexts(band.above))),
    ...groups.flatMap((group) =>
      (group.intervals ?? []).flatMap((interval) =>
        interval.limits.map(({ name, description }) => `${name}: ${description}`),
      ),
    ),
    ...groups.flatMap((group) => linkLabels(group.links ?? [])),
    ...groups.flatMap((group) => (group.trees ?? []).flatMap((tree) => treeDescriptions(tree.roots))),
    ...(page.references ?? []).flatMap((list) => sectionItems(list.nodes)),
    ...described.flatMap((id) => sectionItems(findSection(spec, id)?.nodes ?? [])),
  ]);
}

/** What the page draws and shows, by the ids and the texts its coverage names it with (see coverageErrors). */
export function pageDrawings(
  page: SitePage,
  models: ModelDiagram[],
  texts?: PageTexts,
  spec: SpecSections = new Map(),
): PageDrawings {
  const drawn = new Map(drawingIds(page));
  return {
    drawn,
    models: new Map(models.filter((model) => drawn.has(model.id)).map((model) => [model.id, model.from])),
    references: new Set((page.references ?? []).map((list) => list.id)),
    texts: shownTexts(page, texts, spec),
  };
}

/**
 * The mismatches between where the page's texts say it shows each section and what it draws, an id that names two of
 * the page's drawings, and the notes of a diagram the page does not draw.
 */
export function pageCoverageErrors(
  page: SitePage,
  texts: PageTexts | undefined,
  models: ModelDiagram[],
  spec: SpecSections,
): string[] {
  const drawings = pageDrawings(page, models, texts, spec);
  const ids = drawingIds(page).map(([id]) => id);
  const twice = [...new Set(ids.filter((id, index) => ids.indexOf(id) !== index))];
  return [
    ...twice.map((id) => `${page.viewId} drawings: ${id} names more than one drawing`),
    ...Object.keys(texts?.notes ?? {})
      .filter((id) => !drawings.drawn.has(id))
      .map((id) => `${page.viewId} notes: ${id} is not drawn`),
    ...(texts?.coverage ? coverageErrors(texts.coverage, drawings, spec, page.viewId) : []),
  ];
}
