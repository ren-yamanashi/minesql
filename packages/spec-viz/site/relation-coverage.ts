import type { RelationSpec } from "../extract/relation-spec.ts";

/** Sections that are not the specification itself: the sources it cites. */
const referencesTitle = "参考資料";

/** The sections of the shown documents (but their titles and the references) that the page does not show. */
export function coverageErrors(
  spec: RelationSpec,
  unshown: Record<string, string>,
  shown: string[],
  where: string,
): string[] {
  const all = spec.shown.flatMap((document) => document.sections);
  const references = new Set<string>();
  for (const section of all) {
    if (section.title === referencesTitle || (section.parent && references.has(section.parent)))
      references.add(section.id);
  }
  const required = all.filter((section) => section.depth > 1 && !references.has(section.id)).map(({ id }) => id);
  const ids = all.map(({ id }) => id);
  return [
    ...required
      .filter((id) => !shown.includes(id) && !(id in unshown))
      .map((id) => `${where}: the page does not show ${id}`),
    ...Object.keys(unshown).flatMap((id) => {
      if (!ids.includes(id)) return [`${where} unshown: ${id} is not a section of the specification`];
      return shown.includes(id) ? [`${where} unshown: the page shows ${id}`] : [];
    }),
  ];
}
