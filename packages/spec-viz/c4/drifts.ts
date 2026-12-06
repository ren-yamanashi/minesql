import type { DiagramEdge, DiagramNode, LayoutedView } from "likec4/core/types";

/**
 * What differs between a view's manual layout and the view as the model draws it now, one line per element or
 * relation (`added: element server.probe 'probe'`); empty when they match. `manual` is the view with the manual layout
 * applied and `auto` the view laid out from the model, both with LikeC4's drifts.
 */
export function driftLines(manual: LayoutedView, auto: LayoutedView): string[] {
  if (!manual.drifts || manual.drifts.length === 0) return [];
  const lines = [
    ...auto.nodes.filter((node) => node.drifts).map((node) => `${node.drifts?.join(", ")}: ${element(node)}`),
    ...manual.nodes.filter((node) => node.drifts?.includes("removed")).map((node) => `removed: ${element(node)}`),
    ...auto.edges.filter((edge) => edge.drifts).map((edge) => `${edge.drifts?.join(", ")}: ${relation(edge)}`),
    ...manual.edges.filter((edge) => edge.drifts?.includes("removed")).map((edge) => `removed: ${relation(edge)}`),
  ];
  return lines.length > 0 ? lines : [`${manual.drifts.join(", ")}: view ${manual.id}`];
}

function element(node: DiagramNode): string {
  return `element ${node.id} '${node.title}'`;
}

function relation(edge: DiagramEdge): string {
  return `relation ${edge.source} -> ${edge.target} '${edge.label ?? ""}'`;
}
