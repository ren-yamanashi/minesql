import { useEffect, useState } from "react";
import type { LayoutTable } from "../../site/layouts.ts";
import type { PageSequence } from "../../site/sequences.ts";
import { Band } from "../layout/byte-layouts.tsx";
import { pageChanged } from "../transition/zoom.ts";
import { Stage } from "./stage.tsx";
import { type Position, statesAfter, stepBack, stepForward, unfold } from "./walk.ts";

/** How long the playback stays on a step: the envelope's flight, then time to read its name. */
const stepMilliseconds = 1900;
const start: Position = { choices: [], at: 0 };

/** A sequence diagram of the specification played on a stage, with the controls of the flowcharts' playback. */
export function SequencePlayer({ sequence, tables }: { sequence: PageSequence; tables: LayoutTable[] }) {
  const [ready, setReady] = useState(false);
  const [position, setPosition] = useState(start);
  const [flies, setFlies] = useState(true);
  const [playing, setPlaying] = useState(false);
  const [opened, setOpened] = useState<string>();

  useEffect(() => {
    let live = true;
    // Like the flowcharts, the stage is drawn only after the zoom from the overview has finished.
    void pageChanged().then(() => {
      if (live) setReady(true);
    });
    return () => {
      live = false;
    };
  }, []);

  const { nodes } = sequence;
  const { visits, ask } = unfold(nodes, position.choices);
  const shown = visits.slice(0, position.at);
  const visit = shown.at(-1);
  const waiting = position.at === visits.length ? ask : undefined;
  const ended = position.at > 0 && position.at === visits.length && !ask;
  const running = playing && !ended;

  const forward = (choice?: number) => {
    setFlies(true);
    setOpened(undefined);
    setPosition((current) => stepForward(nodes, current, choice));
  };
  useEffect(() => {
    if (!running || waiting) return;
    const timer = setTimeout(() => {
      setFlies(true);
      setOpened(undefined);
      setPosition((current) => stepForward(nodes, current));
    }, stepMilliseconds);
    return () => clearTimeout(timer);
  }, [running, waiting, nodes, position]);

  const play = () => {
    if (ended) setPosition(start);
    setPlaying(true);
  };
  const table = tables.find((candidate) => candidate.id === opened);
  const label = sequence.title || "シーケンス図";

  return (
    <div className="flow sequence">
      {sequence.title && <h4 className="flow-title">{sequence.title}</h4>}
      <div className="flow-bar">
        <fieldset className="flow-controls" aria-label={`${label}の再生`}>
          {running ? (
            <button type="button" className="flow-button" onClick={() => setPlaying(false)}>
              ⏸ 一時停止
            </button>
          ) : (
            <button type="button" className="flow-button" onClick={play} disabled={!ready}>
              ▶ 再生
            </button>
          )}
          <button
            type="button"
            className="flow-button"
            onClick={() => {
              setPlaying(false);
              setFlies(false);
              setOpened(undefined);
              setPosition((current) => stepBack(nodes, current));
            }}
            disabled={position.at === 0}
          >
            ◀ 1 手戻る
          </button>
          <button
            type="button"
            className="flow-button"
            onClick={() => {
              setPlaying(false);
              forward();
            }}
            disabled={!ready || position.at === visits.length}
          >
            1 手進む ▶
          </button>
          <span className="flow-status" aria-live="polite">
            {status(position.at, waiting !== undefined, ended)}
          </span>
        </fieldset>
        {waiting && (
          <fieldset className="flow-options" aria-label="進む先">
            <span className="stage-ask-block">{waiting.block}</span>
            {waiting.choices.map((choice, index) => (
              <button
                key={`${index} ${choice.label}`}
                type="button"
                className="flow-option-button"
                onClick={() => forward(index)}
              >
                {choice.skip ? "飛ばす" : choice.label}
              </button>
            ))}
          </fieldset>
        )}
      </div>
      <ol className="stage-frames" aria-label="今いるまとまり">
        {(visit?.frames ?? []).map((frame, index) => (
          <li className="stage-frame" key={`${index} ${frame.block}`}>
            <span className="stage-frame-block">{frame.block}</span> {frame.label}
          </li>
        ))}
      </ol>
      {ready && (
        <Stage
          sequence={sequence}
          {...(visit ? { visit } : {})}
          count={position.at}
          flies={flies}
          states={statesAfter(shown)}
          onOpen={(message) => setOpened(message.opens)}
        />
      )}
      {table && (
        <div className="stage-letter">
          <div className="stage-letter-head">
            <span>封筒の中身</span>
            <button type="button" className="flow-button" onClick={() => setOpened(undefined)}>
              閉じる
            </button>
          </div>
          <Band key={table.id} table={table} onOpen={(_, id) => setOpened(id)} bandRef={() => undefined} />
        </div>
      )}
    </div>
  );
}

function status(steps: number, waiting: boolean, ended: boolean): string {
  if (ended) return `${steps} 手で終わり`;
  if (waiting) return steps === 0 ? "進む先を選んでください" : `${steps} 手目: 進む先を選んでください`;
  return steps === 0 ? "" : `${steps} 手目`;
}
