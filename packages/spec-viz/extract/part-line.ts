import type { RootContent } from "mdast";
import type { CoverageSection } from "./coverage-sections.ts";
import { inlineMarkdown, itemText } from "./markdown.ts";

/**
 * The line, in its document, of the one list item (nested ones too) or paragraph of the section whose text starts with
 * `words`; undefined when none does or more than one does.
 */
export function partLine(section: CoverageSection, words: string): number | undefined {
  const found: number[] = [];
  const visit = (node: RootContent) => {
    if (node.type === "list") {
      for (const item of node.children) {
        if (itemText(item).startsWith(words)) found.push(item.position?.start.line ?? 0);
        item.children.slice(1).forEach(visit);
      }
    } else if (node.type === "paragraph" && inlineMarkdown(node.children).startsWith(words)) {
      found.push(node.position?.start.line ?? 0);
    }
  };
  section.nodes.forEach(visit);
  return found.length === 1 ? found[0] : undefined;
}
