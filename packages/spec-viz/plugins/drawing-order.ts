import type { PageTexts } from "../c4/texts.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { withSubsections } from "../extract/section-lines.ts";
import type { PageFlowGroup } from "../site/flows.ts";
import { documentOf } from "./page-scopes.ts";
import type { SectionIndex } from "./section-index.ts";

/** The lists of the drawings of a group, each with the key of the texts that names a drawing of it by its id. */
const lists = [
  ["flows", "flows"],
  ["sequences", "sequences"],
  ["states", "states"],
  ["choices", "choices"],
  ["specTables", "tables"],
  ["prose", "prose"],
  ["intervals", "intervals"],
  ["links", "links"],
  ["ranges", "ranges"],
  ["timelines", "timelines"],
  ["trees", "trees"],
  ["scenarios", "scenarios"],
  ["syntax", "syntax"],
  ["bands", "bands"],
  ["matrices", "matrices"],
  ["byteBands", "bands"],
  ["formulas", "formulas"],
  ["compares", "compare"],
] as const;

type ListKey = (typeof lists)[number][0];

/** What the lists of a group have in common: each drawing's id, the place it is drawn at, and a section's own. */
type Placed = { id: string; at: number; section?: string };

const listOf = (group: PageFlowGroup, list: ListKey) => group[list] as Placed[] | undefined;

/** A drawing of a group: where it is, the id the texts key it by and the key, and the place the page draws it at. */
interface Drawn {
  group: number;
  list: ListKey;
  index: number;
  id: string;
  kind: string;
  at: number;
}

/** The id the texts key a drawing by: a section laid side by side and the formulas of a section by the section's. */
function keyOf(list: ListKey, drawing: Placed): string {
  if (list === "compares" && drawing.section !== undefined) return drawing.section;
  return list === "formulas" ? drawing.id.replace(/ \(formula\)$/, "") : drawing.id;
}

/**
 * The section a drawing of the page is placed in, by the id the texts key it by (see keyOf): a model of models/ at the
 * first section of its `from`, a byte table of another page `bands` places in a section in that section, a byte table
 * of the specification in the section it is in, and a drawing of a section (its diagram or table, or a drawing of its
 * items) in that section. Undefined for an id that names none of these.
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

/**
 * The page's groups with the drawings of each section of its texts' `order` drawn in the order of its list (see
 * orderedDrawings): `models` are the page's models, and `index` gives the sections of the specification.
 */
export function withOrder(
  groups: PageFlowGroup[],
  texts: PageTexts | undefined,
  models: ModelDiagram[],
  index: SectionIndex,
  where: string,
): PageFlowGroup[] {
  const sectionOf = (id: string) => drawingSection(id, models, index, texts?.bands);
  const subsections = (section: string) => withSubsections(index.headings(documentOf(section)), section);
  return orderedDrawings(groups, texts?.order, sectionOf, subsections, where);
}

/**
 * The groups with the drawings of each section of `order` drawn in the order of its list, one after another where the
 * page would draw the first of them. A name is the id the texts key the drawing by, with that key after it when the id
 * keys more than one drawing of the page (`<section id> compare`), as `drawings` names it. `sectionOf` gives the
 * section a drawing is placed in by that id (see drawingSection), and `subsections` the section with those under it,
 * none when it is not a section of the specification. Throws, listing every mismatch: a section that is not one of the
 * specification or is under another section of `order`, a name that names no drawing of the page or more than one, a
 * drawing named twice or not placed in the section, a drawing placed in the section that the list leaves out, and
 * drawings of a section in more than one group of the page.
 */
export function orderedDrawings(
  groups: PageFlowGroup[],
  order: Record<string, string[]> | undefined,
  sectionOf: (id: string) => string | undefined,
  subsections: (section: string) => string[],
  where: string,
): PageFlowGroup[] {
  if (order === undefined) return groups;
  const drawn = groups.flatMap((group, at) =>
    lists.flatMap(([list, kind]) =>
      (listOf(group, list) ?? []).map((drawing, index): Drawn => ({
        group: at,
        list,
        index,
        id: keyOf(list, drawing),
        kind,
        at: drawing.at,
      })),
    ),
  );
  const errors: string[] = [];
  const places = new Map<Drawn, number>();
  for (const [section, names] of Object.entries(order)) {
    const at = `${where} order ${section}`;
    const inside = new Set(subsections(section));
    if (inside.size === 0) {
      errors.push(`${at}: not a section of the specification`);
      continue;
    }
    // A section's list names the drawings of the sections under it, which a list of one of them would order again.
    const above = Object.keys(order).find((other) => other !== section && subsections(other).includes(section));
    if (above !== undefined) {
      errors.push(`${at}: a section under ${above}, which order lists too`);
      continue;
    }
    const placed = (drawing: Drawn) => inside.has(sectionOf(drawing.id) ?? "");
    const found = names.flatMap((name) => {
      const named = drawn.filter((drawing) => drawing.id === name || `${drawing.id} ${drawing.kind}` === name);
      if (named.length !== 1) {
        const many = named.length === 0 ? "names no drawing of the page" : "names more than one drawing of the page";
        errors.push(`${at}: ${name} ${many}`);
      }
      const [drawing] = named;
      if (named.length === 1 && drawing && !placed(drawing)) errors.push(`${at}: ${name} is not placed in the section`);
      return named.length === 1 && drawing ? [drawing] : [];
    });
    errors.push(
      ...found
        .filter((drawing, index) => found.indexOf(drawing) !== index)
        .map((drawing) => `${at}: ${drawing.id} is named twice`),
      ...drawn
        .filter((drawing) => placed(drawing) && !found.includes(drawing))
        .map((drawing) => `${at}: ${drawing.id} is placed in the section, but the list leaves it out`),
      ...(new Set(found.map((drawing) => drawing.group)).size > 1
        ? [`${at}: the drawings are in more than one group`]
        : []),
    );
    const first = Math.min(...found.map((drawing) => drawing.at));
    found.forEach((drawing, index) => places.set(drawing, first + index / found.length));
  }
  if (errors.length > 0) throw new Error(`the texts do not match the page:\n${errors.join("\n")}`);
  const placeOf = (group: number, list: ListKey, index: number) =>
    [...places].find(([drawing]) => drawing.group === group && drawing.list === list && drawing.index === index)?.[1];
  return groups.map((group, at): PageFlowGroup => {
    const moved = lists.flatMap(([list]) => {
      const own = listOf(group, list);
      if (own === undefined) return [];
      const placed = own.map((drawing, index) => ({ ...drawing, at: placeOf(at, list, index) ?? drawing.at }));
      return [[list, placed] as const];
    });
    return { ...group, ...Object.fromEntries(moved) } as PageFlowGroup;
  });
}
