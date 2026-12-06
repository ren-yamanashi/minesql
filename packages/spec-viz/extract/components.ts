import { type Described, findByLabel } from "./labels.ts";
import { beforeSubsections, mermaidBlocks, topLevelItems } from "./markdown.ts";
import { mermaidNodes } from "./mermaid-nodes.ts";
import type { Diagram } from "./types.ts";

/**
 * The diagram of a `## 構成要素` section: its mermaid, each node described by the list item of the same name
 * (see comparableName), or else by the module of the same name. Without a mermaid, the list items alone.
 */
export function componentDiagram(section: string[], modules: Described[]): Diagram {
  const body = beforeSubsections(section);
  const items: Described[] = topLevelItems(body).map((item) => ({
    name: item.name,
    description: [item.description],
  }));
  const source = mermaidBlocks(body)[0];
  if (!source) {
    return {
      nodes: items.map((item, index) => ({
        id: `item${index}`,
        label: item.name,
        kind: "node",
        description: item.description,
      })),
    };
  }
  return {
    mermaid: source,
    nodes: mermaidNodes(source).map((node) => ({
      ...node,
      description: (findByLabel(items, node.label) ?? findByLabel(modules, node.label))?.description ?? [],
    })),
  };
}
