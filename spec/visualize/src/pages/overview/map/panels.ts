import { NODE_HEIGHT } from "../../operate/layout";
import type { TreeNode } from "../../operate/tree";
import { bytesOf } from "../bytes";
import { bytesOpenings } from "../bytes-figure";
import { nodeOpenings, type Opening } from "../node-figure";
import { pathOf, type Step } from "../place";
import { nodePageOf, sampleTree } from "../sample";
import * as nesting from "./nest";
import { placeOfNode, size, world } from "./scene";

export { fitPanel, PANEL, shareOf } from "./nest";

/** A node, or so many steps into its bytes. */
type At = { node: TreeNode; steps: Step[] };

/** What is inside a node or inside a box of another panel. */
export type Panel = nesting.Panel<At>;

export type Shown = nesting.Shown<At>;

/** The heap and the file header have pictures without boxes that open. */
export const hasBytes = ({ kind, name }: Step): boolean =>
  !(kind === "field" && (name === "レコードの領域" || name === "ファイルヘッダー"));

function openingsOf({ node, steps }: At): Opening[] {
  const last = steps.at(-1);
  if (last === undefined) return nodeOpenings(nodePageOf(node));
  return hasBytes(last) ? bytesOpenings(bytesOf(last, node)) : [];
}

const keyOf = ({ node, steps }: At): string => (steps.length === 0 ? node.id : `${node.id}/${pathOf(steps)}`);

export const panels = nesting.nest<At>({
  world,
  roots: sampleTree.nodes.map((node) => ({
    at: { node, steps: [] },
    box: { ...placeOfNode(node.id), width: size.nodeWidth, height: NODE_HEIGHT },
  })),
  openingsOf: (at) =>
    openingsOf(at).map(({ step, box }) => ({ at: { node: at.node, steps: [...at.steps, step] }, box })),
  keyOf,
});

/** The panel at the end of the steps, or the last one on the way that is there. */
export const panelAt = (node: TreeNode, steps: readonly Step[]): Panel | undefined =>
  panels.panelAt(Array.from({ length: steps.length + 1 }, (_, count) => keyOf({ node, steps: steps.slice(0, count) })));

export const { shownPanels, limitsOf, isWithin, panelInMiddle } = panels;

export const isTreeShown = nesting.isWholeShown;
