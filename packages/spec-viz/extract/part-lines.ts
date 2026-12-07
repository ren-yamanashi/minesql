import type { ListItem, RootContent } from "mdast";
import type { CoverageSection } from "./coverage-sections.ts";
import { oneStarting } from "./first-words.ts";
import { inlineMarkdown, itemText } from "./markdown.ts";

/** An item (nested ones too) or a paragraph of a section, with its Markdown and the list item it is, if it is one. */
export interface LinedPart {
  text: string;
  /** The line it starts at in its document. */
  line: number;
  item?: ListItem;
}

/** The items (nested ones too) and the paragraphs of the section, in the order written. */
export function linedParts(section: CoverageSection): LinedPart[] {
  const visit = (node: RootContent): LinedPart[] => {
    if (node.type === "paragraph")
      return [{ text: inlineMarkdown(node.children), line: node.position?.start.line ?? 0 }];
    if (node.type !== "list") return [];
    return node.children.flatMap((item) => [
      { text: itemText(item), line: item.position?.start.line ?? 0, item },
      ...item.children.slice(1).flatMap(visit),
    ]);
  };
  return section.nodes.flatMap(visit);
}

/**
 * The one item or paragraph of the section whose text is `words`, or else the one that starts with them, or the n-th
 * of them for `<words> @<n>` (see first-words.ts); undefined when none does or more than one does, so that a choice
 * by first words breaks when the specification adds a part starting with the same words.
 */
export function partStarting(section: CoverageSection, words: string): LinedPart | undefined {
  return oneStarting(linedParts(section), words, (part) => part.text);
}
