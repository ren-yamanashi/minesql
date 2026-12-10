import type { PageTexts } from "../c4/texts.ts";
import { mainFlowIds } from "../c4/texts-yaml-views.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { withSubsections } from "../extract/section-lines.ts";
import { type PageChooser, pageHeldDrawings } from "../site/compare.ts";
import type { PageFlowGroup } from "../site/flows.ts";
import { type Drawn, groupDrawn, type Move, movedGroups } from "./drawing-moves.ts";
import { documentOf } from "./page-scopes.ts";
import type { SectionIndex } from "./section-index.ts";

/**
 * The section a drawing of the page is placed in, by the id the texts key it by (see drawing-moves.ts): a model of
 * models/ at the first section of its `from`, a byte table of another page `bands` places in a section in that section,
 * a byte table of the specification in the section it is in, and a drawing of a section (its diagram or table, or a
 * drawing of its items) in that section. Undefined for an id that names none of these.
 */
export function drawingSection(
  id: string,
  models: ModelDiagram[],
  index: SectionIndex,
  bands: PageTexts["bands"] = {},
): string | undefined {
  const model = models.find((one) => one.id === id);
  if (model) return model.from[0];
  const band = bands[id];
  if (band !== undefined && typeof band !== "string") return band.in;
  if (index.hasTable(id)) return index.tableSection(id);
  const headings = index.headings(documentOf(id)).map((heading) => heading.id);
  return [id, id.replace(/ \d+$/, ""), id.replace(/ table( \d+)?$/, "")].find((one) => headings.includes(one));
}

/** What the page draws besides its groups, and where it draws from, as its texts' `order` needs them. */
export interface OrderedPage {
  /** The models of models/ the page draws. */
  models: ModelDiagram[];
  /**
   * The class diagrams the page draws above its groups: of models/ by their files, and of the specification the parts
   * of a relation's texts draw by their ids.
   */
  classes: string[];
  /** Whether the page draws from the section (see PageScope.drawsFrom). */
  drawsFrom: (section: string) => boolean;
  /** The elements of the page's diagram the reader chooses one of, whose sections laid side by side hold drawings. */
  chooser?: PageChooser | undefined;
}

/**
 * The page's groups with the drawings each section of its texts' `order` lists drawn in that section in the order of
 * the list (see orderedDrawings). `index` gives the sections of the specification.
 */
export function withOrder(
  groups: PageFlowGroup[],
  texts: PageTexts | undefined,
  page: OrderedPage,
  index: SectionIndex,
  where: string,
): PageFlowGroup[] {
  const subsections = (section: string) => withSubsections(index.headings(documentOf(section)), section);
  const headings = (section: string) => index.headings(documentOf(section)).map((heading) => heading.id);
  const held = pageHeldDrawings({ flows: groups, ...(page.chooser ? { chooser: page.chooser } : {}) });
  return orderedDrawings(
    groups,
    texts?.order,
    {
      sectionOf: (id) => drawingSection(id, page.models, index, texts?.bands),
      subsections,
      pageSection: (section) =>
        subsections(section).some(page.drawsFrom) ||
        headings(section).some((one) => page.drawsFrom(one) && subsections(one).includes(section)),
      classes: page.classes,
      held: new Set(held),
      main: texts?.mainFlow ? mainFlowIds(texts.mainFlow) : [],
    },
    where,
  );
}

/** What orderedDrawings needs of the page besides its groups. */
export interface OrderScope {
  /** The section a drawing is placed in by the id the texts key it by (see drawingSection). */
  sectionOf: (id: string) => string | undefined;
  /** The section with those under it; none when it is not a section of the specification. */
  subsections: (section: string) => string[];
  /** Whether the page draws from the section, from a section under it or from a section above it. */
  pageSection: (section: string) => boolean;
  /** The class diagrams the page draws above its groups, by their files or their ids (see OrderedPage). */
  classes: string[];
  /** The drawings the cells of the sections laid side by side hold, which draw them there only. */
  held: ReadonlySet<string>;
  /** The diagrams the page draws above the others as its main flow. */
  main: string[];
}

/** A drawing a list may name: a drawing of the groups, or a class diagram the page draws above them. */
type Candidate = Drawn | { id: string };

const ofGroups = (one: Candidate): one is Drawn => "group" in one;

/**
 * The groups with the drawings each section of `order` lists drawn one after another, in the order of the list, where
 * the page would draw the first of those placed in the section (or under it): a drawing placed in another section, a
 * drawing of another group, and a class diagram the page would draw above its groups (`classes`) are drawn there, not
 * where they were (see drawing-moves.ts). A name is the id the texts key the drawing by, with that key after it when
 * the id keys more than one drawing of the page (`<section id> compare`), as `drawings` names it. Throws, listing every
 * mismatch: a section that is not one of the specification, is not one of the page (see OrderScope), or is under
 * another section of `order`, a name that names no drawing of the page or more than one, a drawing named twice, a
 * drawing moved that a cell of a section laid side by side holds or that the page draws as its main flow, a list that
 * names no drawing placed in its section or names those of more than one group, and a drawing placed in a section of
 * `order` that no list names.
 */
export function orderedDrawings(
  groups: PageFlowGroup[],
  order: Record<string, string[]> | undefined,
  scope: OrderScope,
  where: string,
): PageFlowGroup[] {
  if (order === undefined) return groups;
  const { sectionOf, subsections, pageSection, held, main } = scope;
  const drawn = groupDrawn(groups);
  const candidates: Candidate[] = [...drawn, ...scope.classes.map((id) => ({ id }))];
  const errors: string[] = [];
  const naming = new Map<Candidate, string>();
  const listed: { at: string; inside: Set<string> }[] = [];
  const moves: Move[] = [];
  for (const [section, names] of Object.entries(order)) {
    const at = `${where} order ${section}`;
    const inside = new Set(subsections(section));
    if (inside.size === 0 || !pageSection(section)) {
      errors.push(`${at}: ${inside.size === 0 ? "not a section of the specification" : "not a section of the page"}`);
      continue;
    }
    // A section's list names the drawings of the sections under it, which a list of one of them would order again.
    const above = Object.keys(order).find((other) => other !== section && subsections(other).includes(section));
    if (above !== undefined) {
      errors.push(`${at}: a section under ${above}, which order lists too`);
      continue;
    }
    listed.push({ at, inside });
    const placed = (one: Candidate): one is Drawn => ofGroups(one) && inside.has(sectionOf(one.id) ?? "");
    const found = names.flatMap((name) => {
      const named = candidates.filter((one) => one.id === name || (ofGroups(one) && `${one.id} ${one.kind}` === name));
      if (named.length === 1) return named;
      const many = named.length === 0 ? "names no drawing of the page" : "names more than one drawing of the page";
      errors.push(`${at}: ${name} ${many}`);
      return [];
    });
    for (const [index, one] of found.entries()) {
      const other = naming.get(one);
      if (found.indexOf(one) !== index) errors.push(`${at}: ${one.id} is named twice`);
      else if (other !== undefined) errors.push(`${at}: ${one.id} is named by the list of ${other} too`);
      naming.set(one, other ?? section);
      if (placed(one)) continue;
      if (held.has(one.id)) errors.push(`${at}: ${one.id} is drawn in a cell of a section laid side by side`);
      if (main.includes(one.id)) errors.push(`${at}: ${one.id} is drawn as the main flow, above the others`);
    }
    const home = found.filter(placed);
    const [first] = home.toSorted((a, b) => a.at - b.at);
    if (!first) errors.push(`${at}: the list names no drawing placed in the section, where the list is drawn`);
    if (new Set(home.map((one) => one.group)).size > 1) errors.push(`${at}: the drawings are in more than one group`);
    if (!first) continue;
    moves.push(
      ...found.map((one, index): Move => ({
        ...(ofGroups(one) ? { drawn: one } : { id: one.id }),
        group: first.group,
        at: first.at + index / found.length,
      })),
    );
  }
  errors.push(
    ...listed.flatMap(({ at, inside }) =>
      drawn
        .filter((one) => inside.has(sectionOf(one.id) ?? "") && !naming.has(one))
        .map((one) => `${at}: ${one.id} is placed in the section, but no list names it`),
    ),
  );
  if (errors.length > 0) throw new Error(`the texts do not match the page:\n${errors.join("\n")}`);
  return movedGroups(groups, moves);
}
