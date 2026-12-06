import { type ReactNode, useEffect, useState } from "react";
import texts from "virtual:ui-texts";
import type { LayoutTable } from "../../site/layouts.ts";
import type { PageSequence, PageStep } from "../../site/sequences.ts";
import { fill } from "../../site/ui-texts.ts";
import { Band } from "../layout/byte-layouts.tsx";
import { pageChanged } from "../transition/zoom.ts";
import { Stage } from "./stage.tsx";
import { type Position, seekTo, statesAfter, stepBack, stepForward, unfold, type Visit } from "./walk.ts";

/** How long the playback stays on a step: the message's move, then time to read its name. */
const stepMilliseconds = 1900;
const start: Position = { choices: [], at: 0 };
const words = texts.playback;

interface SequencePlayerProps {
  sequence: PageSequence;
  /** The byte tables a message can open. */
  tables: LayoutTable[];
  /** What a message that opens no byte table opens (`opens`), drawn with the function that opens another one. */
  letter?: ((id: string, open: (id: string) => void) => ReactNode) | undefined;
  /**
   * Drawn beside the stage, from the visits shown so far, with the function that moves the walk to the first visit whose
   * step passes a test (see seekTo).
   */
  beside?: ((shown: Visit[], seek: (test: (step: PageStep) => boolean) => void) => ReactNode) | undefined;
}

/** A sequence diagram of the specification played on a stage, with the controls of the flowcharts' playback. */
export function SequencePlayer({ sequence, tables, letter, beside }: SequencePlayerProps) {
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

  const seek = (test: (step: PageStep) => boolean) => {
    setPlaying(false);
    setFlies(false);
    setOpened(undefined);
    setPosition((current) => seekTo(nodes, current, test));
  };
  const play = () => {
    if (ended) setPosition(start);
    setPlaying(true);
  };
  const table = tables.find((candidate) => candidate.id === opened);
  const letterShown = !table && opened !== undefined ? letter?.(opened, setOpened) : undefined;
  const head = (
    <>
      <div className="flow-bar">
        <fieldset
          className="flow-controls"
          aria-label={fill(words.controls, { title: sequence.title || words.sequence })}
        >
          {running ? (
            <button type="button" className="flow-button" onClick={() => setPlaying(false)}>
              {words.pause}
            </button>
          ) : (
            <button type="button" className="flow-button" onClick={play} disabled={!ready}>
              {ended ? words.replay : words.play}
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
            {words.back}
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
            {words.forward}
          </button>
          <span className="flow-status" aria-live="polite">
            {status(shown, waiting !== undefined, ended)}
          </span>
        </fieldset>
        {waiting && (
          <fieldset className="flow-options" aria-label={words.options}>
            <span className="stage-ask-block">{waiting.block}</span>
            {waiting.choices.map((choice, index) => (
              <button
                key={`${index} ${choice.label}`}
                type="button"
                className="flow-option-button"
                onClick={() => forward(index)}
              >
                {choice.skip ? words.skip : choice.label}
              </button>
            ))}
          </fieldset>
        )}
      </div>
      <ol className="stage-frames" aria-label={words.blocks}>
        {(visit?.frames ?? []).map((frame, index) => (
          <li className="stage-frame" key={`${index} ${frame.block}`}>
            <span className="stage-frame-block">{frame.block}</span> {frame.label}
          </li>
        ))}
      </ol>
    </>
  );
  const stage = ready && (
    <Stage
      head={head}
      sequence={sequence}
      shown={shown}
      path={visits}
      complete={ask === undefined}
      flies={flies}
      states={statesAfter(shown)}
      onOpen={(message) => setOpened(message.opens)}
    />
  );

  return (
    <div className="flow sequence">
      {sequence.title && <h4 className="flow-title">{sequence.title}</h4>}
      {beside ? (
        <div className="beside beside-wide-only">
          <div className="stage-main">{stage}</div>
          <div className="stage-aside beside-lead">{beside(shown, seek)}</div>
        </div>
      ) : (
        stage
      )}
      {(table || letterShown) && (
        <div className="stage-letter">
          <div className="stage-letter-head">
            <span>{words.letter}</span>
            <button type="button" className="flow-button" onClick={() => setOpened(undefined)}>
              {words.close}
            </button>
          </div>
          {table ? (
            <Band key={table.id} table={table} onOpen={(_, id) => setOpened(id)} bandRef={() => undefined} />
          ) : (
            letterShown
          )}
        </div>
      )}
    </div>
  );
}

/**
 * Where the walk is, in the diagram's words: the n-th message (counting the messages only), or the text of the note;
 * then a choice to make, or the end.
 */
function status(shown: Visit[], waiting: boolean, ended: boolean): string {
  if (ended) return words.ended;
  const last = shown.at(-1);
  const messages = shown.filter((visit) => visit.step.kind === "message").length;
  const at = last?.step.kind === "note" ? last.step.text : fill(words.message, { n: messages });
  if (waiting) return last ? fill(words.waiting, { at }) : words.choose;
  return last ? at : "";
}
