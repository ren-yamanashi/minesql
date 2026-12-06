import mermaid from "mermaid";
import type { DiagramNode } from "../extract/types.ts";

mermaid.initialize({
  startOnLoad: false,
  securityLevel: "strict",
  theme: "neutral",
  // Natural size: the view scales the whole diagram itself, so that ❔ marks placed over it scale along.
  flowchart: { useMaxWidth: false },
});

let renderCount = 0;

/** The mermaid source rendered as an SVG element. */
export async function renderMermaid(source: string): Promise<SVGSVGElement> {
  renderCount += 1;
  const { svg } = await mermaid.render(`spec-viz-${renderCount}`, source);
  const template = document.createElement("template");
  template.innerHTML = svg;
  const element = template.content.firstElementChild;
  if (!(element instanceof SVGSVGElement)) throw new Error("mermaid did not render an SVG element");
  return element;
}

/**
 * The element mermaid drew for a node or a subgraph, found by its DOM id: `<diagram id>-<subgraph id>` for a subgraph,
 * `<diagram id>-flowchart-<node id>-<counter>` for a node.
 */
export function nodeElement(svg: SVGSVGElement, node: DiagramNode): SVGGElement | undefined {
  if (node.kind === "cluster") {
    const cluster = svg.querySelector(`g.cluster[id="${CSS.escape(`${svg.id}-${node.id}`)}"]`);
    return cluster instanceof SVGGElement ? cluster : undefined;
  }
  const prefix = `${svg.id}-flowchart-${node.id}-`;
  return [...svg.querySelectorAll<SVGGElement>("g.node")].find(
    (element) => element.id.startsWith(prefix) && /^\d+$/.test(element.id.slice(prefix.length)),
  );
}
