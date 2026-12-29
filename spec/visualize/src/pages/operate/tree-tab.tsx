import { useMemo, useState } from "react";
import { Controls } from "./controls";
import type { Example } from "./examples";
import { Explanations } from "./explanation";
import { operationText } from "./frame-text";
import { btreeFlows } from "./model-text";
import { useMovingScene } from "./moving-scene";
import { frameOf, placeTree } from "./place";
import { Player, type PlayerState } from "./player";
import { SavedPositionView } from "./saved-position";
import { type Operation, run } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import type { Tree } from "./tree";
import { TreeView } from "./tree-view";
import "./tree-view.css";

export function TreeTab({ player }: { player: PlayerState<Tree, Frame> }) {
  const { before, frames, step, frame } = player;
  const [keyInput, setKeyInput] = useState("55");
  const latchesBefore = frames[step - 1]?.latches ?? [];

  const { size, scenes } = useMemo(() => {
    const trees = [before, ...frames.map((one) => one.tree)];
    const all = frameOf(trees);
    return { size: all, scenes: trees.map((tree) => placeTree(tree, all)) };
  }, [before, frames]);
  const scene = useMovingScene(scenes[frame === undefined ? 0 : step + 1]);

  const start = (tree: Tree, operation: Operation) => player.play(tree, operationText(operation), run(tree, operation));
  // An operation takes the tree that the one before leaves, even when the reader has not reached its last step
  const latest = frames.at(-1)?.tree ?? before;

  return (
    <>
      <Controls
        tree={latest}
        keyInput={keyInput}
        onKeyInput={setKeyInput}
        onRun={(operation) => start(latest, operation)}
        onReset={(tree) => player.play(tree, "", [])}
        onExample={({ tree, operation }: Example) => start(tree, operation)}
      />
      <Player
        flows={btreeFlows}
        player={player}
        explanations={frame !== undefined && <Explanations frame={frame} latchesBefore={latchesBefore} />}
      >
        <TreeView
          tree={frame?.tree ?? before}
          before={frames[step - 1]?.tree ?? before}
          latches={frame?.latches ?? []}
          latchesBefore={latchesBefore}
          scene={scene}
          size={size}
          focus={frame?.focus}
          saved={frame?.saved}
          onPick={(key) => setKeyInput(String(key))}
        />
        {frame?.saved !== undefined && <SavedPositionView saved={frame.saved} tree={frame.tree} />}
        {frame !== undefined && (
          <p className={`operate-output${frame.result === undefined ? "" : " is-returned"}`}>
            <strong>結果</strong>
            {frame.result ?? (frame.output?.length ? `${frame.output.join("、")} (走査の途中)` : "まだ返していない")}
          </p>
        )}
        <ul className="operate-legend">
          <li className="is-focused">このステップで見ているノード</li>
          <li className="is-read">選んだレコード、読んだレコード</li>
          <li className="is-changed">このステップで変わったもの</li>
          <li className="is-hole">
            「跡」は、削除で空いた領域。左から 1
            つずつ使い、ほかの空きとは合わせて使えない。「跡」より小さいレコードを書くと「余り」が残る
          </li>
        </ul>
      </Player>
    </>
  );
}
