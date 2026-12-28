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
import { hasBytes } from "./panels";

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
export const Sheet = memo(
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
