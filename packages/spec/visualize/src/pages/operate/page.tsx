import { useState } from "react";
import { useRoute } from "../../route/route";
import { examples, startTree } from "./examples";
import { operationText } from "./frame-text";
import type { NodePage } from "./node/node-page";
import { nodeExamples, playedOf, startPage } from "./node/node-run";
import { NodeTab } from "./node/node-tab";
import type { NodeFrame } from "./node/node-trace";
import { usePlayer } from "./player";
import { run } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import type { Tree } from "./tree";
import { TreeTab } from "./tree-tab";
import "./page.css";

const TABS = [
  { id: "tree", title: "ツリー全体" },
  { id: "node", title: "ノードの中" },
] as const;

/** The page starts over when a link names another example. */
export default function OperatePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

function Operate({ named }: { named: string | null }) {
  const example = nodeExamples.find(({ title }) => title === named);
  const treeExample = examples.find(({ title }) => title === named);
  const [shown, setShown] = useState<(typeof TABS)[number]["id"]>(example === undefined ? "tree" : "node");
  const tree = usePlayer<Tree, Frame>(
    startTree,
    () =>
      treeExample && {
        before: treeExample.tree,
        title: operationText(treeExample.operation),
        frames: run(treeExample.tree, treeExample.operation),
      },
  );
  const node = usePlayer<NodePage, NodeFrame>(startPage, () => example && playedOf(example.page, example.operation));
  return (
    <div className="operate">
      <div className="operate-tabs">
        {TABS.map(({ id, title }) => (
          <button key={id} type="button" aria-pressed={shown === id} onClick={() => setShown(id)}>
            {title}
          </button>
        ))}
      </div>
      {shown === "tree" ? <TreeTab player={tree} /> : <NodeTab player={node} />}
    </div>
  );
}
