import type { List, ListItem, RootContent } from "mdast";
import { inlineMarkdown, itemText, parseMarkdown } from "./markdown.ts";
import type { UnreadFlow } from "./process-flows.ts";
import { parseStateDiagram, type StateDiagram } from "./state-diagram.ts";

/** What the text under the diagram's heading says a state is: `名前 (`id`): 説明`, with the items nested under it. */
export interface StateMeaning {
  state: string;
  /** The name the text gives the state (`受付済み`). */
  name: string;
  /** Markdown. */
  description: string;
  /** The nested items, as Markdown. */
  details: string[];
}

/** A top-level item of the bullet lists under a diagram's heading, with the text of each item nested under it. */
export interface SectionList {
  title: string;
  /** Markdown. */
  items: string[];
}

/** A state diagram of a document, with what the text under its heading says each of its states is. */
export interface ProcessStateDiagram {
  /** `<document>#<heading>`: the heading the diagram is under. */
  id: string;
  heading?: string;
  /** The line the diagram starts at: of its document, or in a group, of the group's documents read one by one. */
  at: number;
  diagram: StateDiagram;
  meanings: StateMeaning[];
  /** The top-level items of the bullet lists under the heading, in the order written. */
  lists: SectionList[];
  /** The section of the heading right above the diagram, as a module's flows give it (see moduleFlows). */
  section?: string;
}

/** The state diagrams of every section of a document, in the order written. */
export async function documentStates(
  markdown: string,
  document: string,
): Promise<{ states: ProcessStateDiagram[]; unread: UnreadFlow[] }> {
  const states: ProcessStateDiagram[] = [];
  const unread: UnreadFlow[] = [];
  const ids = new Set<string>();
  let title: string | undefined;
  let under: RootContent[] = [];
  const nodes = parseMarkdown(markdown).children;
  for (const [index, node] of nodes.entries()) {
    if (node.type === "heading") {
      title = inlineMarkdown(node.children);
      const rest = nodes.slice(index + 1);
      const next = rest.findIndex((later) => later.type === "heading");
      under = next === -1 ? rest : rest.slice(0, next);
    }
    if (node.type !== "code" || node.lang !== "mermaid" || !/^\s*stateDiagram(?:-v2)?\b/.test(node.value)) continue;
    const base = `${document}#${title ?? ""}`;
    let id = base;
    for (let count = 2; ids.has(id); count++) id = `${base} ${count}`;
    ids.add(id);
    try {
      const diagram = await parseStateDiagram(node.value);
      states.push({
        id,
        ...(title === undefined ? {} : { heading: title }),
        at: node.position?.start.line ?? 0,
        diagram,
        meanings: stateMeanings(under, diagram.states),
        lists: sectionLists(under),
      });
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      unread.push({ id, reason, at: node.position?.start.line ?? 0 });
    }
  }
  return { states, unread };
}

/**
 * The meanings of the states among the items of the bullet lists (nested ones included): an item `名前 (`id`): 説明`
 * gives the state `id` its name and description, and `名前 (`a`) → 名前 (`b`): 説明` gives both states the same
 * description. The first item that names a state gives its meaning.
 */
export function stateMeanings(nodes: RootContent[], states: string[]): StateMeaning[] {
  const found = new Map<string, StateMeaning>();
  const visit = (list: List) => {
    for (const item of list.children) {
      const match = /^(.+?): (.+)$/s.exec(itemText(item));
      const nested = item.children.flatMap((child) => (child.type === "list" ? [child] : []));
      for (const [, name, state] of match?.[1]?.matchAll(/([^\s()→]+)\s*\(`([^`]+)`\)/g) ?? []) {
        if (!name || !state || !states.includes(state) || found.has(state)) continue;
        const details = nested.flatMap((child) => child.children.map(itemText));
        found.set(state, { state, name, description: match?.[2]?.trim() ?? "", details });
      }
      nested.forEach(visit);
    }
  };
  for (const node of nodes) if (node.type === "list") visit(node);
  return states.flatMap((state) => found.get(state) ?? []);
}

/**
 * The top-level item of the bullet lists among the nodes that lists the states (`名前 (`id`)` at the head of each item
 * nested under it, before a colon or an arrow): the one whose items name every one of `states` and no other state.
 * Undefined when no item does.
 */
export function ownStateItem(nodes: RootContent[], states: string[]): ListItem | undefined {
  const named = (item: ListItem) =>
    item.children
      .flatMap((child) => (child.type === "list" ? child.children : []))
      .flatMap((nested) => /^.+?\s*\(`([^`]+)`\)$/s.exec((itemText(nested).split(/[:→]/)[0] ?? "").trim())?.[1] ?? []);
  return nodes
    .flatMap((node) => (node.type === "list" ? node.children : []))
    .find((item) => {
      const found = named(item);
      return (
        found.length > 0 &&
        found.every((state) => states.includes(state)) &&
        states.every((state) => found.includes(state))
      );
    });
}

/** The top-level items of the bullet lists among the nodes, each with the items nested under it. */
export function sectionLists(nodes: RootContent[]): SectionList[] {
  return nodes.flatMap((node) =>
    node.type === "list"
      ? node.children.map((item) => ({
          title: itemText(item),
          items: item.children.flatMap((child) => (child.type === "list" ? child.children.map(itemText) : [])),
        }))
      : [],
  );
}
