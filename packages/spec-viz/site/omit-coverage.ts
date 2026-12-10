import type { SectionPart } from "../extract/section-parts.ts";

/**
 * The errors of the parts of a section `omit` names, which the site shows on no page: a part also named by another key
 * (`others`, by the key), and a part the page shows, by the way `shownBy` gives (a drawing `drawn` names, a section
 * shown as written, or the way the page shows the part's text). `label` starts the error of a part.
 */
export function omitErrors(
  omit: SectionPart[],
  others: Record<string, ReadonlySet<SectionPart>>,
  shownBy: (part: SectionPart) => string | undefined,
  label: (part: SectionPart) => string,
): string[] {
  return omit.flatMap((part) => {
    const way = shownBy(part);
    return [
      ...Object.entries(others)
        .filter(([, named]) => named.has(part))
        .map(([key]) => `${label(part)} is also in ${key}`),
      ...(way === undefined ? [] : [`${label(part)} is shown by ${way}`]),
    ];
  });
}
