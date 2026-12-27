import { NODE_HEIGHT } from "../../operate/layout";
import type { TreeNode } from "../../operate/tree";
import { bytesOf } from "../bytes";
import { bytesOpenings } from "../bytes-figure";
import { nodeOpenings, type Opening } from "../node-figure";
import { pathOf, type Step } from "../place";
import { nodePageOf, sampleTree } from "../sample";
import { placeOfNode, size, world } from "./scene";
import { type Box, fit, meets, type Size, type View, visible } from "../../../map/view";

/** The size at which every panel is laid out, before it shrinks into the box that opens it. */
export const PANEL: Size = { width: 1120, height: 760 };

/** Room beside a panel for the buttons and the small tree, in pixels. */
const SIDE = 250;
/** The sizes of a panel, as shares of the largest that fits the window, at which it starts to show and is shown in full. */
const FADE = { from: 0.4, to: 0.5 };
/** A picture larger than this is behind the panels inside it, and its edges would be as wide as the window. */
const MOST = 60;

/** What is inside a node or inside a box of another panel. */
export type Panel = {
  node: TreeNode;
  steps: Step[];
  /** The box that opens it, and the panel in the middle of the box, both in units of the tree. */
  cover: Box;
  inside: Box;
};

export type Shown = Panel & { detail: number };

function panelIn(node: TreeNode, steps: Step[], cover: Box): Panel {
  const scale = Math.min(cover.width / PANEL.width, cover.height / PANEL.height);
  const [width, height] = [PANEL.width * scale, PANEL.height * scale];
  return {
    node,
    steps,
    cover,
    inside: {
      x: cover.x + (cover.width - width) / 2,
      y: cover.y + (cover.height - height) / 2,
      width,
      height,
    },
  };
}

/** The heap and the file header have pictures without boxes that open. */
export const hasBytes = ({ kind, name }: Step): boolean =>
  !(kind === "field" && (name === "レコードの領域" || name === "ファイルヘッダー"));

function openingsOf({ node, steps }: Panel): Opening[] {
  const last = steps.at(-1);
  if (last === undefined) return nodeOpenings(nodePageOf(node));
  return hasBytes(last) ? bytesOpenings(bytesOf(last, node)) : [];
}

function panelsIn(panel: Panel): Panel[] {
  const { node, steps, inside } = panel;
  const scale = inside.width / PANEL.width;
  return openingsOf(panel).map(({ step, box }) =>
    panelIn(node, [...steps, step], {
      x: inside.x + box.x * scale,
      y: inside.y + box.y * scale,
      width: box.width * scale,
      height: box.height * scale,
    }),
  );
}

const nodePanels = sampleTree.nodes.map((node) =>
  panelIn(node, [], { ...placeOfNode(node.id), width: size.nodeWidth, height: NODE_HEIGHT }),
);

/** The panel at the end of the steps, or the last one on the way that is there. */
export function panelAt(node: TreeNode, steps: readonly Step[]): Panel | undefined {
  let panel = nodePanels.find((one) => one.node.id === node.id);
  for (let at = 1; panel !== undefined && at <= steps.length; at += 1) {
    const path = pathOf(steps.slice(0, at));
    const next = panelsIn(panel).find((one) => pathOf(one.steps) === path);
    if (next === undefined) return panel;
    panel = next;
  }
  return panel;
}

export const fitPanel = ({ inside }: Panel, port: Size): View => fit(inside, port, SIDE);

/** How large the panel is drawn, where 1 is the largest that fits the window. */
export const shareOf = (panel: Panel, { scale }: View, port: Size): number => scale / fitPanel(panel, port).scale;

/** The panels in the window that are large enough to see, each after the one that it is in. */
export function shownPanels(view: View, port: Size): Shown[] {
  const seen = visible(view, port);
  const open = (panels: Panel[]): Shown[] =>
    panels.flatMap((panel) => {
      const share = shareOf(panel, view, port);
      if (share <= FADE.from || !meets(panel.cover, seen)) return [];
      const detail = Math.min(1, (share - FADE.from) / (FADE.to - FADE.from));
      const isBehind = (panel.inside.width / PANEL.width) * view.scale > MOST;
      return [...(isBehind ? [] : [{ ...panel, detail }]), ...open(panelsIn(panel))];
    });
  return open(nodePanels);
}

export const isTreeShown = ({ scale }: View): boolean => scale <= MOST;

/** The scales the reader can zoom to: from a bit less than the whole tree to well into the last panel in sight. */
export function limitsOf(view: View, port: Size): [number, number] {
  const whole = fit(world, port).scale;
  const deepest = shownPanels(view, port).map((panel) => fitPanel(panel, port).scale);
  return [whole * 0.8, Math.max(whole, ...deepest) * 16];
}

/** Whether the panel is the other one or somewhere inside it. */
export const isWithin = (panel: Panel, other: Panel): boolean =>
  panel.node === other.node &&
  `${pathOf(panel.steps)}/`.startsWith(other.steps.length === 0 ? "" : `${pathOf(other.steps)}/`);

/** The panel that fills the middle of the window, which is where the reader is. */
export function panelInMiddle(shown: Shown[], { x, y }: View): Shown | undefined {
  return shown.findLast(({ cover, detail }) => detail === 1 && meets(cover, { x, y, width: 0, height: 0 }));
}
