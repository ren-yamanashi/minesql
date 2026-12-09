import { type ReactNode, use, useEffect, useState } from "react";
import texts from "virtual:ui-texts";
import type { LayoutTable } from "../../site/layouts.ts";
import type { PageSequence, PageStep } from "../../site/sequences.ts";
import { fill } from "../../site/ui-texts.ts";
import { Band } from "../layout/byte-layouts.tsx";
import { OpenOnPageContext } from "../layout/table-pages.ts";
import { pageChanged } from "../transition/zoom.ts";
import { announcement, type Shown } from "../ui/announcement.ts";
import { Figure } from "../ui/figure.tsx";
import { NamedList } from "../ui/list.tsx";
import { Panel } from "../ui/panel.tsx";
import { PlayerBar } from "../ui/player-bar.tsx";
import { Heading } from "../ui/section.tsx";
import { Stage } from "./stage.tsx";
import { type Position, seekTo, statesAfter, stepBack, stepForward, unfold, type Visit } from "./walk.ts";

/** How long the playback stays on a step: the message's move, then time to read its name. */
const stepMilliseconds = 1900;
const start: Position = { choices: [], at: 0 };
const words = texts.playback;

interface SequencePlayerProps {
  sequence: PageSequence;
  /** The byte tables of the page a message can open; a message opens a table of another page on that page. */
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
  const openOnPage = use(OpenOnPageContext);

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
  const table = tables.find((candidate) => candidate.id === opened);
  const letterShown = !table && opened !== undefined ? letter?.(opened, setOpened) : undefined;
  const at = status(shown, waiting !== undefined, ended);
  const head = (
    <>
      <PlayerBar
        name={sequence.title || words.sequence}
        ready={ready}
        playing={running}
        ended={ended}
        canBack={position.at > 0}
        canForward={position.at < visits.length}
        status={at}
        announcement={announcement(texts.announce, at, shownOn(visit, sequence))}
        onPlay={() => {
          if (ended) setPosition(start);
          setPlaying(true);
        }}
        onPause={() => setPlaying(false)}
        onBack={() => {
          setPlaying(false);
          setFlies(false);
          setOpened(undefined);
          setPosition((current) => stepBack(nodes, current));
        }}
        onForward={() => {
          setPlaying(false);
          forward();
        }}
        lead={waiting && <span className="stage-ask-block">{waiting.block}</span>}
        options={waiting?.choices.map((choice, index) => ({
          key: `${index} ${choice.label}`,
          label: choice.skip ? words.skip : choice.label,
          onChoose: () => forward(index),
        }))}
      />
      <NamedList className="stage-frames" name={words.blocks}>
        {(visit?.frames ?? []).map((frame, index) => (
          <li className="stage-frame" key={`${index} ${frame.block}`}>
            <span className="stage-frame-block">{frame.block}</span> {frame.label}
          </li>
        ))}
      </NamedList>
    </>
  );
  const stage = ready && (
    <Figure name={sequence.title ? fill(texts.figure.sequence, { title: sequence.title }) : words.sequence}>
      <Stage
        head={head}
        sequence={sequence}
        shown={shown}
        path={visits}
        complete={ask === undefined}
        flies={flies}
        states={statesAfter(shown)}
        onOpen={(message) => {
          if (message.opensPage !== undefined && message.opens !== undefined && openOnPage) {
            openOnPage(message.opensPage, message.opens);
          } else setOpened(message.opens);
        }}
      />
    </Figure>
  );

  return (
    <div className="flow sequence">
      {sequence.title && <Heading className="flow-title">{sequence.title}</Heading>}
      {beside ? (
        <div className="beside beside-wide-only">
          <div className="stage-main">{stage}</div>
          <div className="stage-aside beside-lead">{beside(shown, seek)}</div>
        </div>
      ) : (
        stage
      )}
      {(table || letterShown) && (
        <Panel
          className="stage-letter"
          headClassName="stage-letter-head"
          title={words.letter}
          closeLabel={words.close}
          onClose={() => setOpened(undefined)}
        >
          {table ? (
            <Band key={table.id} table={table} onOpen={(_, id) => setOpened(id)} bandRef={() => undefined} />
          ) : (
            letterShown
          )}
        </Panel>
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

/** What the stage shows at the visit, for the announcement of the step. */
function shownOn(visit: Visit | undefined, sequence: PageSequence): Shown | undefined {
  const step = visit?.step;
  if (!step) return undefined;
  const nameOf = (id: string) => sequence.participants.find((participant) => participant.id === id)?.name ?? id;
  return step.kind === "message"
    ? { template: "message", values: { from: nameOf(step.from), to: nameOf(step.to), text: step.text } }
    : { template: "note", values: { over: step.over.map(nameOf).join(", ") } };
}
