import type { PageMeta } from "./pages";

type NamedPage = PageMeta & { name: string };

export type NavigationItem = { label: string; page: NamedPage; isCurrent: boolean };

const isSameGroup = (a: NamedPage, b: NamedPage): boolean =>
  a.group !== undefined && a.group === b.group && a.module === b.module;

const listed = (pages: readonly NamedPage[]): NamedPage[] => pages.filter(({ order }) => order !== undefined);

/**
 * The items of the navigation in the header. The pages of a group are one item, which leads to the first of them.
 * The pages must be in their order.
 */
export function navigationOf(pages: readonly NamedPage[], current?: NamedPage): NavigationItem[] {
  return listed(pages)
    .filter((page, at, all) => !all.slice(0, at).some((earlier) => isSameGroup(earlier, page)))
    .map((page) => ({
      label: page.group ?? page.title,
      page,
      isCurrent: current !== undefined && (page.name === current.name || isSameGroup(page, current)),
    }));
}

/** The pages to switch between above the current page. Empty unless its group has two pages or more. */
export function tabsOf(pages: readonly NamedPage[], current?: NamedPage): NamedPage[] {
  if (current === undefined) return [];
  const tabs = listed(pages).filter((page) => isSameGroup(page, current));
  return tabs.length > 1 ? tabs : [];
}
