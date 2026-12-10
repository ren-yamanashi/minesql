import type { Rewording, SectionCoverage } from "../c4/texts-yaml-coverage.ts";
import type { CoverageSection } from "../extract/coverage-sections.ts";
import { partNamed, type SectionPart, sectionParts } from "../extract/section-parts.ts";
import { applyEdits, comparisonRange, rewordedEdits, rewordingErrors, textEdits } from "./display-words.ts";
import { omitErrors } from "./omit-coverage.ts";
import type { DrawingKind, PageDrawings } from "./section-coverage.ts";

/**
 * Where the parts of a section go: shown by the page (a drawing, a table or its text), left for later, told by the
 * table of support, shown on no page as the site decided (`omit`), or nowhere.
 */
export interface PartWays {
  shown: SectionPart[];
  later: SectionPart[];
  support: SectionPart[];
  omit: SectionPart[];
  unassigned: SectionPart[];
  /**
   * Words of `read`, `later`, `support`, `omit`, `trim` and `reword` that name no one part, drawings `drawn` names that
   * are not of the section, parts of `support` that are also in `read` or `later` or that a drawing `drawn` names shows,
   * parts of `omit` that are also in another of those keys or that the page shows (see site/omit-coverage.ts), parts
   * of `trim` that are also in `support` or `later` or have no comparison with MySQL to leave out, parts of `reword`
   * that are also in `support`, `later` or `trim` or whose rewordings cannot be made (see rewordingErrors), and parts
   * of `trim` and `reword` the page does not write as text as they edit it.
   */
  errors: string[];
}

/**
 * The parts of the section `support` names (a table or a diagram by its id, as `later` does), and every part for
 * `support: true`. partWays finds the words that name no one part.
 */
export function supportParts(section: CoverageSection, shown: SectionCoverage): SectionPart[] {
  const parts = sectionParts(section);
  return shown.support === true ? parts : namedParts(parts, shown.support ?? [], true).parts;
}

/** The parts of the section `trim` names. partWays finds the words that name no one part. */
export function trimParts(section: CoverageSection, shown: SectionCoverage): SectionPart[] {
  return namedParts(sectionParts(section), shown.trim ?? [], false).parts;
}

/** The parts of the section `reword` names, each with its rewordings. partWays finds the words that name no one part. */
export function rewordParts(
  section: CoverageSection,
  shown: SectionCoverage,
): { part: SectionPart; rewordings: Rewording[] }[] {
  const parts = sectionParts(section);
  return Object.entries(shown.reword ?? {}).flatMap(([first, rewordings]) => {
    const part = partNamed(parts, first);
    return part ? [{ part, rewordings }] : [];
  });
}

/** The parts the words name, a table or a diagram also by its id when `byId`, and the words that name no one part. */
function namedParts(parts: SectionPart[], words: string[], byId: boolean): { parts: SectionPart[]; unnamed: string[] } {
  const drawing = (id: string) => {
    const found = parts.filter((part) => (part.kind === "table" || part.kind === "diagram") && part.text === id);
    return found.length === 1 ? found[0] : undefined;
  };
  const named = words.map((first) => ({ first, part: (byId ? drawing(first) : undefined) ?? partNamed(parts, first) }));
  return {
    parts: named.flatMap(({ part }) => part ?? []),
    unnamed: named.filter(({ part }) => !part).map(({ first }) => first),
  };
}

/** Whether the drawing draws the table or the diagram: by its id and kind, or a view by the flowchart of its parts. */
function draws({ id, kind }: { id: string; kind: DrawingKind }, part: SectionPart): boolean {
  if (part.kind === "table") return kind === "table" && id === part.text;
  if (part.kind !== "diagram") return false;
  return (kind === part.diagram && id === part.text) || (kind === "view" && part.diagram === "flowchart");
}

/**
 * Sorts the parts of the section by how the page shows them. A table or a diagram is shown when `drawn` names a drawing
 * of its id and kind (a flowchart also when `drawn` names a view, a sequence diagram also when `models` names a model
 * that replaces it and a page draws, see `page.replaces`), any other part when the page takes its text as the
 * page writes it (`page.texts`, see `page.shownAs`), any page writes it in notes from this section (`page.noted`),
 * or `read` names it as one the drawings show, and every part when
 * `drawn` names the section shown as written. `later` names the parts the page does not show yet, `support` those
 * the table of support tells, and `omit` those the site shows on no page, a table or a diagram by its id; a part of
 * `omit` the page shows is an error, as the page leaves it out only by not naming it. `trim` and `reword` change how
 * the page writes its parts,
 * not where they go, and name only a paragraph, an item or a heading the page writes as text as they edit it
 * (`page.writes` has its text with their edits, see textEdits and rewordedEdits, or it is a part of the section shown
 * as written). Whether a page shows a part of `support` by its text or by a drawing `drawn` does not name is found
 * apart (see site/support-coverage.ts).
 */
export function partWays(section: CoverageSection, shown: SectionCoverage, page: PageDrawings, at: string): PartWays {
  const parts = sectionParts(section);
  const errors: string[] = [];
  const empty = { shown: [], later: [], support: [], omit: [], unassigned: [], errors };
  if (shown.later === true) return { ...empty, later: parts };
  if (shown.support === true) return { ...empty, support: parts };
  if (shown.omit === true) return { ...empty, omit: parts };
  const named = (key: "read" | "later" | "support" | "omit" | "trim") => {
    const found = namedParts(parts, shown[key] === true ? [] : (shown[key] ?? []), key !== "read" && key !== "trim");
    errors.push(...found.unnamed.map((words) => `${at} ${key}: no one part starts with ${words}`));
    return new Set(found.parts);
  };
  const read = named("read");
  const later = named("later");
  const support = named("support");
  const omit = named("omit");
  const trim = named("trim");
  const drawn = (shown.drawn ?? []).flatMap((id) => {
    const kind = page.drawn.get(id);
    return kind === undefined ? [] : [{ id, kind }];
  });
  const written = drawn.find((drawing) => drawing.kind === "prose" && drawing.id === section.id);
  // A page does not edit a part of the kind other (a code block), even in a section shown as written (see
  // displayNodes). Only the text as edited tells that a page writes the part edited (see SiteDrawings).
  const writes = (part: SectionPart, edited: string) =>
    part.kind !== "other" && (written !== undefined || page.writes.has(edited));
  for (const part of trim) {
    const label = `${at} trim: ${partLabel(part)}`;
    if (support.has(part)) errors.push(`${label} is also in support`);
    if (later.has(part)) errors.push(`${label} is also in later`);
    if (!comparisonRange(part.text)) errors.push(`${label} has no parenthesis that starts with MySQL`);
    if (!writes(part, applyEdits(part.text, textEdits(part.text, true)))) {
      errors.push(`${label} is not a text the page writes`);
    }
  }
  errors.push(...rewordErrors(parts, shown, { support, later, trim }, writes, at));
  for (const { id, kind } of drawn) {
    // An interval diagram is drawn from the items of the section with its id, not from a table or a diagram, and a
    // section shown as written has its id too.
    const whole = kind === "interval" || kind === "prose";
    const own = whole ? id === section.id : parts.some((part) => draws({ id, kind }, part));
    if (!own) errors.push(`${at}: ${id} is not drawn from this section`);
  }
  // A sequence diagram a model the section's `models` names replaces is shown by the model.
  const replacing = (part: SectionPart) =>
    part.diagram === "sequenceDiagram"
      ? (shown.models ?? []).find((model) => page.models.has(model) && page.replaces?.get(model) === part.text)
      : undefined;
  const drawnBy = (part: SectionPart) => {
    if (written) return written;
    const model = replacing(part);
    if (model !== undefined) return { id: model, kind: "model" };
    return part.kind === "table" || part.kind === "diagram" ? drawn.find((one) => draws(one, part)) : undefined;
  };
  for (const part of support) {
    const label = `${at} support: ${partLabel(part)}`;
    if (read.has(part)) errors.push(`${label} is also in read`);
    if (later.has(part)) errors.push(`${label} is also in later`);
    const by = drawnBy(part);
    if (by) errors.push(`${label} is shown by ${by.kind} ${by.id}`);
  }
  // The way the page shows the part as text (`notes` for a note any page writes from this section).
  const textWay = (part: SectionPart) => {
    if (part.kind === "table" || part.kind === "diagram") return undefined;
    const text = page.shownAs?.(part.text) ?? part.text;
    return page.texts.get(text) ?? (page.noted?.get(section.id)?.has(text) === true ? "notes" : undefined);
  };
  const reword = new Set(Object.keys(shown.reword ?? {}).flatMap((first) => partNamed(parts, first) ?? []));
  const others = { read, later, support, trim, reword };
  const way = (part: SectionPart) => {
    const by = drawnBy(part);
    return by ? `${by.kind} ${by.id}` : textWay(part);
  };
  errors.push(...omitErrors([...omit], others, way, (part) => `${at} omit: ${partLabel(part)}`));
  const left = (part: SectionPart) => support.has(part) || omit.has(part);
  const isShown = (part: SectionPart) =>
    !left(part) &&
    (drawnBy(part) !== undefined ||
      (part.kind !== "table" && part.kind !== "diagram" && read.has(part)) ||
      textWay(part) !== undefined);
  const unshown = parts.filter((part) => !isShown(part) && !left(part));
  return {
    shown: parts.filter(isShown),
    later: unshown.filter((part) => later.has(part)),
    support: parts.filter((part) => support.has(part)),
    omit: parts.filter((part) => omit.has(part) && !support.has(part)),
    unassigned: unshown.filter((part) => !later.has(part)),
    errors,
  };
}

/**
 * The errors of `reword`: words that name no one part, parts named twice, also in `support`, `later` or `trim`, or
 * not among those the page `writes` as text as reworded, and rewordings the part's text keeps the page from making
 * (see rewordingErrors).
 */
function rewordErrors(
  parts: SectionPart[],
  shown: SectionCoverage,
  others: Record<"support" | "later" | "trim", Set<SectionPart>>,
  writes: (part: SectionPart, edited: string) => boolean,
  at: string,
): string[] {
  const named = new Set<SectionPart>();
  return Object.entries(shown.reword ?? {}).flatMap(([first, rewordings]) => {
    const part = partNamed(parts, first);
    if (!part) return [`${at} reword: no one part starts with ${first}`];
    const label = `${at} reword: ${partLabel(part)}`;
    if (named.has(part)) return [`${label} is named twice`];
    named.add(part);
    return [
      ...(["support", "later", "trim"] as const)
        .filter((key) => others[key].has(part))
        .map((key) => `${label} is also in ${key}`),
      ...rewordingErrors(part.text, rewordings).map((error) => `${label} ${error}`),
      ...(writes(part, applyEdits(part.text, rewordedEdits(part.text, rewordings)))
        ? []
        : [`${label} is not a text the page writes`]),
    ];
  });
}

/** The part as a report names it: a table or a diagram by its id, any other part by the first 40 characters of its text. */
export function partLabel(part: SectionPart): string {
  return part.kind === "table" || part.kind === "diagram" ? part.text : part.text.slice(0, 40);
}

/**
 * The parts of a section of a finished document that the page neither shows, leaves for later, leaves to the table of
 * support nor omits, as errors.
 */
export function unassignedErrors(ways: PartWays, at: string): string[] {
  return ways.unassigned.map((part) => `${at}: the ${part.kind} ${partLabel(part)} is not shown`);
}

/** How many parts of the sections are shown, left for later, told by the table of support, omitted, and not assigned. */
export interface PartCount {
  shown: number;
  later: number;
  support: number;
  omit: number;
  unassigned: number;
}

export function countParts(ways: PartWays[]): PartCount {
  return ways.reduce(
    (sum, way) => ({
      shown: sum.shown + way.shown.length,
      later: sum.later + way.later.length,
      support: sum.support + way.support.length,
      omit: sum.omit + way.omit.length,
      unassigned: sum.unassigned + way.unassigned.length,
    }),
    { shown: 0, later: 0, support: 0, omit: 0, unassigned: 0 },
  );
}

/** Every part of a section no page shows, unassigned. */
export function unshownSection(section: CoverageSection): PartWays {
  return { shown: [], later: [], support: [], omit: [], unassigned: sectionParts(section), errors: [] };
}
