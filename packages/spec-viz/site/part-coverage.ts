import type { SectionCoverage } from "../c4/texts-yaml-coverage.ts";
import type { CoverageSection } from "../extract/coverage-sections.ts";
import { partNamed, type SectionPart, sectionParts } from "../extract/section-parts.ts";
import type { DrawingKind, PageDrawings } from "./section-coverage.ts";

/** Where the parts of a section go: shown by the page (a drawing, a table or its text), left for later, or nowhere. */
export interface PartWays {
  shown: SectionPart[];
  later: SectionPart[];
  unassigned: SectionPart[];
  /** Words of `read` and `later` that name no one part, and drawings `drawn` names that are not of the section. */
  errors: string[];
}

/** Whether the drawing draws the table or the diagram: by its id and kind, or a view by the flowchart of its parts. */
function draws({ id, kind }: { id: string; kind: DrawingKind }, part: SectionPart): boolean {
  if (part.kind === "table") return kind === "table" && id === part.text;
  if (part.kind !== "diagram") return false;
  return (kind === part.diagram && id === part.text) || (kind === "view" && part.diagram === "flowchart");
}

/**
 * Sorts the parts of the section by how the page shows them. A table or a diagram is shown when `drawn` names a drawing
 * of its id and kind (a flowchart also when `drawn` names a view), any other part when the page takes its text
 * (`page.texts`) or `read` names it as one the drawings show, and every part when `drawn` names the section shown as
 * written. `later` names the parts the page does not show yet, a table or a diagram by its id.
 */
export function partWays(section: CoverageSection, shown: SectionCoverage, page: PageDrawings, at: string): PartWays {
  const parts = sectionParts(section);
  const errors: string[] = [];
  if (shown.later === true) return { shown: [], later: parts, unassigned: [], errors };
  const drawing = (id: string) => {
    const found = parts.filter((part) => (part.kind === "table" || part.kind === "diagram") && part.text === id);
    return found.length === 1 ? found[0] : undefined;
  };
  const named = (key: "read" | "later") =>
    new Set(
      (shown[key] === true ? [] : (shown[key] ?? [])).flatMap((words) => {
        const part = (key === "later" ? drawing(words) : undefined) ?? partNamed(parts, words);
        if (!part) errors.push(`${at} ${key}: no one part starts with ${words}`);
        return part ? [part] : [];
      }),
    );
  const read = named("read");
  const later = named("later");
  const drawn = (shown.drawn ?? []).flatMap((id) => {
    const kind = page.drawn.get(id);
    return kind === undefined ? [] : [{ id, kind }];
  });
  for (const { id, kind } of drawn) {
    // An interval diagram is drawn from the items of the section with its id, not from a table or a diagram, and a
    // section shown as written has its id too.
    const whole = kind === "interval" || kind === "prose";
    const own = whole ? id === section.id : parts.some((part) => draws({ id, kind }, part));
    if (!own) errors.push(`${at}: ${id} is not drawn from this section`);
  }
  const written = drawn.some((drawing) => drawing.kind === "prose" && drawing.id === section.id);
  const isShown = (part: SectionPart) =>
    written ||
    (part.kind === "table" || part.kind === "diagram"
      ? drawn.some((drawing) => draws(drawing, part))
      : read.has(part) || page.texts.has(part.text));
  return {
    shown: parts.filter(isShown),
    later: parts.filter((part) => !isShown(part) && later.has(part)),
    unassigned: parts.filter((part) => !isShown(part) && !later.has(part)),
    errors,
  };
}

/** The part as a report names it: a table or a diagram by its id, any other part by the first 40 characters of its text. */
export function partLabel(part: SectionPart): string {
  return part.kind === "table" || part.kind === "diagram" ? part.text : part.text.slice(0, 40);
}

/** The parts of a section of a finished document that the page neither shows nor leaves for later, as errors. */
export function unassignedErrors(ways: PartWays, at: string): string[] {
  return ways.unassigned.map((part) => `${at}: the ${part.kind} ${partLabel(part)} is not shown`);
}

/** How many parts of the sections are shown, left for later, and not assigned. */
export interface PartCount {
  shown: number;
  later: number;
  unassigned: number;
}

export function countParts(ways: PartWays[]): PartCount {
  return ways.reduce(
    (sum, way) => ({
      shown: sum.shown + way.shown.length,
      later: sum.later + way.later.length,
      unassigned: sum.unassigned + way.unassigned.length,
    }),
    { shown: 0, later: 0, unassigned: 0 },
  );
}

/** Every part of a section no page shows, unassigned. */
export function unshownSection(section: CoverageSection): PartWays {
  return { shown: [], later: [], unassigned: sectionParts(section), errors: [] };
}
