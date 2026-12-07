import type { TreeTexts } from "../c4/texts-yaml-trees.ts";
import { type CoverageSection, itemStartingWith, sectionItems } from "../extract/coverage-sections.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { readTree, type TreeNode } from "../extract/trees.ts";

/** A node of a tree as the page draws it, with the nodes below it. */
export interface PageTreeNode extends Omit<TreeNode, "children"> {
  /** The items of the tree's sections that describe the node (Markdown), shown on hover and focus. */
  description: string[];
  children: PageTreeNode[];
}

/** A tree of models/ as the page draws it. */
export interface PageTree {
  id: string;
  /** Empty when the page shows no title above the tree. */
  title: string;
  /** Orders the tree among the page's diagrams, at the heading of the first section it is drawn from. */
  at: number;
  roots: PageTreeNode[];
}

/**
 * The module's trees of models/ (`models`), drawn as the page's texts say. Throws, listing every mismatch: a tree
 * without texts or texts without a tree, a section the module's documents (`documents`) do not have, a flowchart that
 * is not a tree (see readTree), a described node the tree does not have, and words that do not name one item of the
 * tree's sections.
 */
export async function pageTrees(
  models: ModelDiagram[],
  texts: Record<string, TreeTexts> | undefined,
  documents: DocumentLines[],
  where: string,
): Promise<PageTree[]> {
  const own = models.filter((model) => model.kind === "tree");
  const errors = Object.keys(texts ?? {})
    .filter((id) => !own.some((model) => model.id === id))
    .map((id) => `${where} trees: ${id} is not a tree of models/`);
  const trees: PageTree[] = [];
  for (const model of own) {
    const at = `${where} trees ${model.id}`;
    const shown = texts?.[model.id];
    const sections = model.from.map((id) => sectionAt(documents, id));
    errors.push(
      ...(shown ? [] : [`${where} trees: no texts for ${model.id}`]),
      ...model.from
        .filter((_, index) => sections[index] === undefined)
        .map((id) => `${at}: ${id} is not a section of the module's documents`),
    );
    const roots = await readTree(model.source, model.tags).catch((error: unknown) => {
      const message = error instanceof Error ? error.message : String(error);
      errors.push(...message.split("\n").map((line) => `${at}: ${line}`));
      return undefined;
    });
    const [first] = sections;
    if (!shown || !roots || !first || sections.includes(undefined)) continue;
    const items = sections.flatMap((section) => (section ? sectionItems(section.nodes) : []));
    const ids = new Set(nodeIds(roots));
    const described = new Map(
      Object.entries(shown.described ?? {}).map(([id, words]) => {
        if (!ids.has(id)) errors.push(`${at} described: ${id} is not a node`);
        const found = words.map((first) => itemStartingWith(items, first));
        errors.push(
          ...words
            .filter((_, index) => found[index] === undefined)
            .map((first) => `${at} described ${id}: no one item starts with ${first}`),
        );
        return [id, found.flatMap((item) => item ?? [])];
      }),
    );
    const withDescription = (node: TreeNode): PageTreeNode => ({
      ...node,
      description: described.get(node.id) ?? [],
      children: node.children.map(withDescription),
    });
    trees.push({ id: model.id, title: shown.title, at: first.at, roots: roots.map(withDescription) });
  }
  if (errors.length > 0) throw new Error(`the trees cannot be drawn:\n${errors.join("\n")}`);
  return trees;
}

/** The section with the id among the documents, with the line of its heading in the documents read one by one. */
function sectionAt(documents: DocumentLines[], id: string): (CoverageSection & { at: number }) | undefined {
  const document = documents.find((candidate) => id.startsWith(`${candidate.document}#`));
  const section = document?.sections.find((candidate) => candidate.id === id);
  return section && document ? { ...section, at: document.offset + section.line } : undefined;
}

function nodeIds(nodes: TreeNode[]): string[] {
  return nodes.flatMap((node) => [node.id, ...nodeIds(node.children)]);
}

/** The items of the specification the tree shows as the descriptions of its nodes. */
export function treeDescriptions(nodes: PageTreeNode[]): string[] {
  return nodes.flatMap((node) => [...node.description, ...treeDescriptions(node.children)]);
}
