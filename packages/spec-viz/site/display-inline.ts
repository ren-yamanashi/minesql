import type { Blockquote, ListItem, PhrasingContent, RootContent } from "mdast";
import { inlineMarkdown } from "../extract/markdown.ts";
import type { TextDisplay, TextEdit } from "./display-words.ts";

/**
 * The inline nodes with one edit made, its places counted in their Markdown (see inlineMarkdown): the words of the edit
 * go into the first text it changes or in place of the first node it leaves out whole, whichever comes first, and a
 * node with nothing left is left out. A code span is never cut (an edit of the site does not start or end in one), only
 * left out whole.
 */
function editOnce(nodes: PhrasingContent[], edit: TextEdit): PhrasingContent[] {
  let words = edit.text;
  const cut = (list: PhrasingContent[], from: number): PhrasingContent[] => {
    let at = from;
    return list.flatMap((node): PhrasingContent[] => {
      const start = at;
      at += inlineMarkdown([node]).length;
      if (at <= edit.start || start >= edit.end) return [node];
      if (node.type === "text") {
        const value = node.value.slice(0, Math.max(edit.start - start, 0)) + words + node.value.slice(edit.end - start);
        words = "";
        return value === "" ? [] : [{ ...node, value }];
      }
      if ("children" in node) {
        const children = cut(node.children as PhrasingContent[], start);
        return children.length === 0 ? [] : [{ ...node, children } as PhrasingContent];
      }
      if (start < edit.start || at > edit.end) return [node];
      const value = words;
      words = "";
      return value === "" ? [] : [{ type: "text", value }];
    });
  };
  return cut(nodes, 0);
}

/** The inline nodes with the edits the page makes to their text (see TextDisplay). */
export function displayPhrasing(nodes: PhrasingContent[], display: TextDisplay): PhrasingContent[] {
  return [...display(inlineMarkdown(nodes))].sort((a, b) => b.start - a.start).reduce(editOnce, nodes);
}

/**
 * The nodes with the edits the page makes to the text of each paragraph and heading, those in lists and quotes
 * included: an item's text is its first paragraph.
 */
export function displayNodes(nodes: RootContent[], display: TextDisplay): RootContent[] {
  return nodes.map((node) => displayNode(node, display));
}

function displayNode(node: RootContent, display: TextDisplay): RootContent {
  switch (node.type) {
    case "paragraph":
      return { ...node, children: displayPhrasing(node.children, display) };
    case "heading":
      return { ...node, children: displayPhrasing(node.children, display) };
    case "list":
      return {
        ...node,
        children: node.children.map((item) => ({
          ...item,
          children: displayNodes(item.children, display) as ListItem["children"],
        })),
      };
    case "blockquote":
      return { ...node, children: displayNodes(node.children, display) as Blockquote["children"] };
    default:
      return node;
  }
}
