import { useState } from "react";
import { Explanations } from "../explanation";
import { keyOf, LARGEST } from "../key-input";
import { btreeFlows } from "../model-text";
import { Player, type PlayerState } from "../player";
import { emptyPage, type NodePage } from "./node-page";
import { nodeExamples, type NodeOperation, operationNames, playedOf, refusalOf, startPage } from "./node-run";
import type { NodeFrame } from "./node-trace";
import { NodeView } from "./node-view";

export function NodeTab({ player }: { player: PlayerState<NodePage, NodeFrame> }) {
  const { before, frames, step, frame } = player;
  const [keyInput, setKeyInput] = useState("55");
  const key = keyOf(keyInput);
  const latest = frames.at(-1)?.page ?? before;

  const start = (page: NodePage, operation: NodeOperation) => {
    const { before: first, title, frames: run } = playedOf(page, operation);
    player.play(first, title, run);
  };
  const refusals = (["insert", "delete"] as const).flatMap((kind) => {
    const refusal = key === undefined ? undefined : refusalOf(latest, { kind, key });
    return refusal === undefined ? [] : [{ kind, refusal }];
  });

  return (
    <>
      <div className="operate-controls">
        <div className="operate-row">
          <label>
            キー
            <input
              type="number"
              min="1"
              max={LARGEST}
              value={keyInput}
              onChange={(event) => setKeyInput(event.target.value)}
            />
          </label>
        </div>
        <div className="operate-row">
          {(["insert", "delete"] as const).map((kind) => (
            <button
              key={kind}
              type="button"
              disabled={key === undefined || refusals.some((one) => one.kind === kind)}
              onClick={() => key !== undefined && start(latest, { kind, key })}
            >
              {operationNames[kind]}
            </button>
          ))}
          {refusals.map(({ kind, refusal }) => (
            <span key={kind} className="node-refusal">
              {operationNames[kind]}できない: {refusal}
            </span>
          ))}
        </div>
        <div className="operate-row is-quiet">
          <span>例で見る</span>
          {nodeExamples.map(({ title, page, operation }) => (
            <button key={title} type="button" onClick={() => start(page, operation)}>
              {title}
            </button>
          ))}
        </div>
        <div className="operate-row is-quiet">
          <span>ノードを作り直す</span>
          <button type="button" onClick={() => player.play(startPage, "", [])}>
            最初のノード
          </button>
          <button type="button" onClick={() => player.play(emptyPage, "", [])}>
            空のノード
          </button>
        </div>
      </div>
      <Player flows={btreeFlows} player={player} explanations={frame !== undefined && <Explanations frame={frame} />}>
        <NodeView
          page={frame?.page ?? before}
          before={frames[step - 1]?.page ?? before}
          focus={frame?.focus}
          onPick={(picked) => setKeyInput(String(picked))}
        />
        <ul className="operate-legend">
          <li className="is-focused">このステップで見ているもの</li>
          <li className="is-read">読んだレコード</li>
          <li className="is-changed">このステップで変わったもの</li>
          <li className="is-hole">削除で空いた領域。1 番目から順に、次の挿入で使う</li>
        </ul>
      </Player>
    </>
  );
}
