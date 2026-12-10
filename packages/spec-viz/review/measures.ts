import type { SitePage } from "../site/pages.ts";
import type { GroupCount } from "../site/coverage-report.ts";
import { pageWords } from "./page-words.ts";

/** The file of the counts of `vp run coverage` among the measures of a tree, one line for each group. */
export const coverageFile = "coverage.txt";
/** The file of the model the structure diagrams are drawn from, among the measures of a tree. */
const diagramsFile = "diagrams.txt";
const pagesDir = "pages/";
const pageEnding = ".txt";

/** The counts of a group as `vp run coverage` names them, on one line that starts with the group. */
export function coverageLine({ group, covered, uncovered, parts }: GroupCount): string {
  const counts = [
    `covered ${covered}`,
    `uncovered ${uncovered}`,
    `parts shown ${parts.shown}`,
    `later ${parts.later}`,
    `support ${parts.support}`,
    `omit ${parts.omit}`,
    `unassigned ${parts.unassigned}`,
  ];
  return `${group}: ${counts.join(", ")}`;
}

/** The file of a page's words: `pages/index.txt` for the overview, `pages/<path>.txt` for another page. */
export function pageFile(path: string): string {
  return `${pagesDir}${path === "/" ? "index" : path.slice(1)}${pageEnding}`;
}

/** The path of the page whose words a file keeps; undefined when the file is not one of them. */
export function pagePath(file: string): string | undefined {
  if (!file.startsWith(pagesDir) || !file.endsWith(pageEnding)) return undefined;
  const name = file.slice(pagesDir.length, -pageEnding.length);
  return name === "index" ? "/" : `/${name}`;
}

/**
 * The measures of a tree, by the paths of their files: the counts of the groups, ordered by the characters of their
 * names (which every locale orders the same way), the model the structure diagrams are drawn from (`diagrams`, which
 * holds the titles and the descriptions of their elements and the words of their relations that the pages do not), and
 * the words of each page.
 */
export function measuredFiles(groups: GroupCount[], diagrams: string, pages: SitePage[]): Map<string, string> {
  const ordered = [...groups].sort((a, b) => (a.group < b.group ? -1 : a.group > b.group ? 1 : 0));
  return new Map([
    [coverageFile, `${ordered.map(coverageLine).join("\n")}\n`],
    [diagramsFile, diagrams],
    ...pages.map((page) => [pageFile(page.path), `${pageWords(page).join("\n")}\n`] as const),
  ]);
}
