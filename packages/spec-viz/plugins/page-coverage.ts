import type { PageTexts } from "../c4/texts.ts";
import type { SpecSections } from "../extract/coverage-sections.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { type PageCompare, pageHeldDrawings } from "../site/compare.ts";
import { noteTexts, type PageFlowGroup } from "../site/flows.ts";
import { linkLabels } from "../site/links.ts";
import { notesErrors, pageNotes } from "../site/noted-drawings.ts";
import { pageTexts, type SitePage } from "../site/pages.ts";
import { anchorOf } from "../site/relation-blocks.ts";
import { relationPlaces } from "../site/relation-split.ts";
import { classReadItems } from "../site/models.ts";
import {
  coverageErrors,
  type DrawingKind,
  notedTexts,
  type PageDrawings,
  type SiteDrawings,
} from "../site/section-coverage.ts";
import type { PageStateDiagram } from "../site/states.ts";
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
    ...of(group.timelines, "timeline"),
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
 * The texts of the parts of the specification the page shows as the page writes them (`shownAs` writes those its
 * texts name), by the way they are shown: the notes it draws (see pageNotes, and those below its class diagrams),
 * the items above its tables and its bands, the limits of its interval diagrams, the labels of the lines of its
 * drawings of links, the descriptions of the nodes of its trees, the items of its matrices' marks and its formulas, the
 * items of the sections laid side by side, the descriptions of the classes of its class
 * diagrams and the items those diagrams show (see site/models.ts), and the texts of its relation.
 */
function textWays(
  page: SitePage,
  texts: PageTexts | undefined,
  spec: SpecSections,
  shownAs: (text: string) => string,
): [string, string[]][] {
  const groups = [...(page.flows ?? []), ...(page.mainFlow ? [page.mainFlow.group] : [])];
  const each = (pick: (group: PageFlowGroup) => string[]) => groups.flatMap(pick);
  return [
    ["notes", Object.values(pageNotes(page)).flatMap(noteTexts)],
    ["notes", (page.classes ?? []).flatMap((diagram) => noteTexts(diagram.notes ?? []))],
    ["choices intro", each((group) => (group.choices ?? []).flatMap((table) => (table.intro ? [table.intro] : [])))],
    ["bands above", each((group) => (group.bands ?? []).flatMap((band) => noteTexts(band.above)))],
    [
      "intervals",
      each((group) =>
        (group.intervals ?? []).flatMap((interval) =>
          interval.limits.map(({ name, description }) => `${name}: ${description}`),
        ),
      ),
    ],
    ["links", each((group) => linkLabels(group.links ?? []))],
    ["trees", each((group) => (group.trees ?? []).flatMap((tree) => treeDescriptions(tree.roots)))],
    [
      "matrices",
      each((group) => (group.matrices ?? []).flatMap((matrix) => matrix.rows.flatMap((row) => row.mark ?? []))),
    ],
    ["formulas", each((group) => (group.formulas ?? []).map((formula) => formula.item))],
    ["compare", each((group) => (group.compares ?? []).flatMap((compare) => compare.texts))],
    ["compare", (page.chooser?.options ?? []).flatMap((option) => option.compare.texts)],
    [
      "class descriptions",
      (page.classes ?? []).flatMap((diagram) => diagram.classes.flatMap((own) => own.description)),
    ],
    [
      "classDiagram",
      Object.values(texts?.classes ?? {}).flatMap((own) =>
        classReadItems(own, spec).flatMap((item) => (item === undefined ? [] : [shownAs(item)])),
      ),
    ],
    ["the relation's texts", relationOf(page)?.texts ?? []],
  ];
}

/** The items of the cells of the section laid side by side: of its texts, all but the items that title its columns. */
const cellTexts = (compare: PageCompare): string[] =>
  compare.rows
    .flatMap((row) => [...row.left, ...row.right])
    .flatMap((cell) => (cell.kind === "items" ? noteTexts(cell.items) : []));

/** What a state diagram writes whole: the items nested in a state's item, the titles of its lists, and its events. */
const stateTexts = (diagram: PageStateDiagram): string[] => [
  ...diagram.states.flatMap((state) => state.meaning?.slice(1) ?? []),
  ...(diagram.sideStates ? [diagram.sideStates.title] : []),
  ...(diagram.events ? [diagram.events.title, ...diagram.events.items] : []),
];

/**
 * The texts of the parts of the specification the page writes whole as text (see PageDrawings): those of `ways` but
 * the items its class diagrams read and the texts of its sections laid side by side, then the items of those
 * sections' cells and what its state diagrams write whole.
 */
function writtenTexts(page: SitePage, ways: [string, string[]][]): Set<string> {
  const groups = [...(page.flows ?? []), ...(page.mainFlow ? [page.mainFlow.group] : [])];
  const compares = [
    ...groups.flatMap((group) => group.compares ?? []),
    ...(page.chooser?.options ?? []).map((option) => option.compare),
  ];
  return new Set([
    ...ways.flatMap(([way, found]) => (way === "classDiagram" || way === "compare" ? [] : found)),
    ...compares.flatMap(cellTexts),
    ...groups.flatMap((group) => (group.states ?? []).flatMap(stateTexts)),
  ]);
}

/**
 * What the page draws and shows, by the ids and the texts its coverage names it with (see coverageErrors); `shownAs`
 * is how the page writes a text of the specification (see site/display-words.ts). `taken` gives the sections the
 * drawings the page takes from other pages are drawn from, by the ids its texts key their notes by: the items of those
 * sections the notes show (below any drawing, a class diagram too) are noted as those of `notesFrom` are, since the
 * page that names such a section is another.
 */
export function pageDrawings(
  page: SitePage,
  models: ModelDiagram[],
  texts?: PageTexts,
  spec: SpecSections = new Map(),
  shownAs: (text: string) => string = (text) => text,
  taken: Record<string, string[]> = {},
): PageDrawings {
  const drawn = new Map(drawingIds(page));
  const ways = textWays(page, texts, spec, shownAs);
  const notesFrom = { ...texts?.notesFrom };
  for (const [id, from] of Object.entries(taken)) notesFrom[id] = [...(notesFrom[id] ?? []), ...from];
  const classNotes = (page.classes ?? []).map((diagram) => [diagram.id, diagram.notes ?? []] as const);
  const notes = { ...pageNotes(page), ...Object.fromEntries(classNotes) };
  return {
    drawn,
    models: new Map(models.filter((model) => drawn.has(model.id)).map((model) => [model.id, model.from])),
    texts: new Map(ways.flatMap(([way, found]) => found.map((text): [string, string] => [text, way]))),
    writes: writtenTexts(page, ways),
    noted: notedTexts(notes, notesFrom, spec, shownAs),
    shownAs,
  };
}

/** The ids of coverage's sections the page may not name (`covers`, see plugins/page-scopes.ts). */
export function unownedCoverage(
  texts: PageTexts | undefined,
  covers: (section: string) => boolean,
  where: string,
): string[] {
  return Object.keys(texts?.coverage?.sections ?? {})
    .filter((id) => !covers(id))
    .map((id) => `${where} coverage ${id}: not a section the page shows`);
}

/**
 * The mismatches between where the page's texts say it shows each section and what it draws (or what any page of the
 * site draws, `site`), an id that names two of the page's drawings, notes the page does not draw (see notesErrors),
 * and a child page linked to after a drawing the page does not draw or draws only in a cell of a section laid side by
 * side. `shownAs` is how the page writes a text of the specification (see pageDrawings).
 */
export function pageCoverageErrors(
  page: SitePage,
  texts: PageTexts | undefined,
  models: ModelDiagram[],
  spec: SpecSections,
  shownAs?: (text: string) => string,
  site?: SiteDrawings,
): string[] {
  const own = pageDrawings(page, models, texts, spec, shownAs);
  const drawings = site ? { ...own, ...site } : own;
  const ids = drawingIds(page).map(([id]) => id);
  const twice = [...new Set(ids.filter((id, index) => ids.indexOf(id) !== index))];
  const where = pageTexts(page);
  const linkable = new Set([
    ...[...(page.flows ?? []), ...(page.mainFlow ? [page.mainFlow.group] : [])].flatMap(groupDrawingIds),
    ...(page.classes ?? []).map(({ id }) => id),
  ]);
  const shown = relationOf(page);
  const places = new Set(shown ? relationPlaces(shown.parts) : []);
  const held = new Set(pageHeldDrawings(page));
  const inCell = "is drawn in a cell of a section laid side by side, which does not draw";
  const nowhere =
    "is not a drawing of the page's flows nor a class diagram of models/ the page draws" +
    (shown ? " nor a section the relation's texts show under a heading" : "");
  return [
    ...twice.map((id) => `${where} drawings: ${id} names more than one drawing`),
    ...notesErrors(page, Object.keys(texts?.notes ?? {}), own.drawn, where),
    ...(page.childLinks ?? [])
      .filter(({ after }) => !places.has(anchorOf(after)) && (held.has(after) || !linkable.has(after)))
      .map(({ after }) => `${where} children: ${after} ${held.has(after) ? `${inCell} the link after it` : nowhere}`),
    ...(texts?.coverage ? coverageErrors(texts.coverage, drawings, spec, where) : []),
  ];
}
