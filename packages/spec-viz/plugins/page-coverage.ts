import type { PageTexts } from "../c4/texts.ts";
import { sectionItems, type SpecSections } from "../extract/coverage-sections.ts";
import type { ModelDiagram } from "../extract/models.ts";
import type { PageCompare } from "../site/compare.ts";
import { noteTexts, type PageFlowGroup } from "../site/flows.ts";
import { linkLabels } from "../site/links.ts";
import { pageTexts, type SitePage } from "../site/pages.ts";
import { anchorOf } from "../site/relation-blocks.ts";
import { relationPlaces } from "../site/relation-split.ts";
import { coverageErrors, type DrawingKind, findSection, type PageDrawings } from "../site/section-coverage.ts";
import { treeDescriptions } from "../site/trees.ts";

const of = (found: { id: string }[] | undefined, kind: DrawingKind) =>
  (found ?? []).map((drawing): [string, DrawingKind] => [drawing.id, kind]);

/** The tables laid in the columns of the sections laid side by side. */
const comparedTables = (compares: PageCompare[]) =>
  compares.flatMap((compare) =>
    compare.rows.flatMap((row) => [...row.left, ...row.right].flatMap((cell) => (cell.kind === "table" ? [cell] : []))),
  );

/** What the page shows of its relation's texts: those of a relation's page or of its child page. */
const relationOf = (page: SitePage) => page.relation ?? page.relationShown;

/** The drawings of a group of the page's flows with their kinds: a matrix and a byte table drawn as a band are tables. */
function groupDrawingKinds(group: PageFlowGroup): [string, DrawingKind][] {
  return [
    ...of(group.flows, "flowchart"),
    ...of(group.sequences, "sequenceDiagram"),
    ...of(group.states, "stateDiagram"),
    ...of(group.choices, "table"),
    ...of(
      (group.specTables ?? []).flatMap((drawing) => drawing.tables),
      "table",
    ),
    ...of(group.prose, "prose"),
    ...of(group.intervals, "interval"),
    ...of(group.links, "links"),
    ...of(group.ranges, "ranges"),
    ...of(group.trees, "tree"),
    ...of(group.scenarios, "scenario"),
    ...of(group.syntax, "syntax"),
    ...of(group.bands, "band"),
    ...of(group.matrices, "table"),
    ...of(group.byteBands, "table"),
    ...of(group.formulas, "formula"),
    ...of(comparedTables(group.compares ?? []), "table"),
  ];
}

const groupDrawingIds = (group: PageFlowGroup) => groupDrawingKinds(group).map(([id]) => id);

/** Every drawing and table the page draws with its kind, in the order found: an id twice names two drawings. */
function drawingIds(page: SitePage): [string, DrawingKind][] {
  const groups = [...(page.flows ?? []), ...(page.mainFlow ? [page.mainFlow.group] : [])];
  return [
    [page.viewId, "view"],
    ...of(
      page.moreDiagrams?.map((more) => ({ id: more.viewId })),
      "view",
    ),
    ...groups.flatMap(groupDrawingKinds),
    ...of(
      (page.layouts ?? []).flatMap((group) => group.tables),
      "table",
    ),
    ...of(page.classes, "classDiagram"),
    ...of(comparedTables((page.chooser?.options ?? []).map((option) => option.compare)), "table"),
    ...of(
      page.drawnTables?.map((id) => ({ id })),
      "table",
    ),
    ...(relationOf(page)?.drawn ?? []),
  ];
}

/**
 * The texts of the parts of the specification the page shows as they are written: the notes below its drawings, the
 * items above its tables and its bands, the limits of its interval diagrams, the labels of the lines of its drawings of
 * links, the descriptions of the nodes of its trees, the items of its matrices' marks and its formulas, the items of
 * the sections laid side by side, its references, its claims with their sources, and the items of the sections its
 * class diagrams describe (each one a description of a class, or one its diagrams show, see site/models.ts).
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
    ...groups.flatMap((group) =>
      (group.matrices ?? []).flatMap((matrix) => matrix.rows.flatMap((row) => row.mark ?? [])),
    ),
    ...groups.flatMap((group) => (group.formulas ?? []).map((formula) => formula.item)),
    ...groups.flatMap((group) => (group.compares ?? []).flatMap((compare) => compare.texts)),
    ...(page.chooser?.options ?? []).flatMap((option) => option.compare.texts),
    ...(page.references ?? []).flatMap((list) => sectionItems(list.nodes)),
    ...(page.claims ?? []).flatMap((list) => list.texts),
    ...described.flatMap((id) => sectionItems(findSection(spec, id)?.nodes ?? [])),
    ...(relationOf(page)?.texts ?? []),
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
    claims: new Set(
      (page.claims ?? []).flatMap((list) => [
        ...(list.intro.length > 0 ? [list.id] : []),
        ...list.groups.map((group) => group.id),
      ]),
    ),
    texts: shownTexts(page, texts, spec),
  };
}

/**
 * The mismatches between where the page's texts say it shows each section and what it draws, an id that names two of
 * the page's drawings, the notes of a diagram the page does not draw, and a child page linked to after a drawing the
 * page does not draw.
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
  const where = pageTexts(page);
  const flowIds = new Set(
    [...(page.flows ?? []), ...(page.mainFlow ? [page.mainFlow.group] : [])].flatMap(groupDrawingIds),
  );
  const shown = relationOf(page);
  const places = new Set(shown ? relationPlaces(shown.parts) : []);
  return [
    ...twice.map((id) => `${where} drawings: ${id} names more than one drawing`),
    ...Object.keys(texts?.notes ?? {})
      .filter((id) => !drawings.drawn.has(id))
      .map((id) => `${where} notes: ${id} is not drawn`),
    ...(page.childLinks ?? [])
      .filter((link) => !flowIds.has(link.after) && !places.has(anchorOf(link.after)))
      .map(
        (link) =>
          `${where} children: ${link.after} is not a drawing of the page's flows` +
          (shown ? " nor a section the relation's texts show under a heading" : ""),
      ),
    ...(texts?.coverage ? coverageErrors(texts.coverage, drawings, spec, where) : []),
  ];
}
