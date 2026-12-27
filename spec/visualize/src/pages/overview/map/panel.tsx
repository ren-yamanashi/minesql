import { memo } from "react";
import type { TreeNode } from "../../operate/tree";
import { bytesOf } from "../bytes";
import { BytesLevel } from "../bytes-level";
import { HeaderValues } from "../header-values";
import { HeapLevel } from "../heap-level";
import { NodeLevel } from "../node-level";
import { type PartName, partTexts, rulesHref } from "../parts";
import { pathOf, type Step } from "../place";
import { kindOf, sampleTree } from "../sample";
import { hasBytes, PANEL, shareOf, type Shown } from "./panels";
import type { Size, View } from "../../../map/view";

export function titleOf(node: TreeNode, steps: readonly Step[]): string {
  const last = steps.at(-1);
  if (last === undefined) return `${kindOf(sampleTree, node)} (ページ ${node.page})`;
  return hasBytes(last) ? bytesOf(last, node).title : last.name;
}

function partOf(steps: readonly Step[]): PartName {
  const last = steps.at(-1);
  if (last === undefined) return "ノード";
  if (last.kind === "directory") return "ページディレクトリ";
  if (last.name === "page-header") return "ページヘッダー";
  return last.name in partTexts ? (last.name as PartName) : "レコード";
}

function Content({ node, steps }: { node: TreeNode; steps: readonly Step[] }) {
  const last = steps.at(-1);
  if (last === undefined) return <NodeLevel node={node} />;
  if (!hasBytes(last)) {
    return last.name === "ファイルヘッダー" ? <HeaderValues node={node} of="file" /> : <HeapLevel node={node} />;
  }
  return (
    <>
      {last.name === "page-header" && <HeaderValues node={node} of="page" />}
      <BytesLevel node={node} steps={steps} bytes={bytesOf(last, node)} />
    </>
  );
}

/** Drawn again only for another place, since the map moves many times a second. */
const Sheet = memo(
  function Sheet({ node, steps }: { node: TreeNode; steps: readonly Step[] }) {
    const rules = rulesHref(partOf(steps));
    return (
      <>
        <h2>
          {titleOf(node, steps)}
          {rules !== undefined && <a href={rules}>規則を見る</a>}
        </h2>
        <Content node={node} steps={steps} />
      </>
    );
  },
  (before, after) => before.node === after.node && pathOf(before.steps) === pathOf(after.steps),
);

/** The shares of its largest size at which what is around the panel starts to fade and is the faintest. */
const VEIL = { from: 0.7, to: 0.95 };

type Props = {
  panel: Shown;
  /** Whether the reader is in this panel. */
  isHere: boolean;
  /** Whether it stands over the panels beside it, as the one the reader is in and those in it do. */
  isAbove: boolean;
  view: View;
  port: Size;
};

/** Placed in pixels of the window, since a browser has no transform exact enough for a box in a box in a box. */
export function PanelView({ panel, isHere, isAbove, view, port }: Props) {
  const { node, steps, cover, inside, detail } = panel;
  const { scale } = view;
  const share = shareOf(panel, view, port);
  const veil = isHere ? Math.min(1, Math.max(0, (share - VEIL.from) / (VEIL.to - VEIL.from))) : 0;
  return (
    <div
      className={`overview-panel${detail === 1 ? " is-open" : ""}`}
      style={{
        zIndex: isAbove ? 1 : 0,
        boxShadow: `0 0 0 100vmax color-mix(in srgb, var(--surface) ${veil * 92}%, transparent)`,
        left: (cover.x - view.x) * scale + port.width / 2,
        top: (cover.y - view.y) * scale + port.height / 2,
        width: cover.width * scale,
        height: cover.height * scale,
        opacity: detail,
      }}
    >
      <div
        className="overview-sheet"
        style={{
          ...PANEL,
          left: (inside.x - cover.x) * scale,
          top: (inside.y - cover.y) * scale,
          transform: `scale(${(inside.width * scale) / PANEL.width})`,
        }}
      >
        <Sheet node={node} steps={steps} />
      </div>
    </div>
  );
}
