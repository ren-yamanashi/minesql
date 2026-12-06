import { type CSSProperties, useLayoutEffect, useRef, useState } from "react";
import type { PageMessage, PageSequence } from "../../site/sequences.ts";
import { flight } from "./flight.ts";
import type { Visit } from "./walk.ts";

interface StageProps {
  sequence: PageSequence;
  /** The visit the stage shows; none before the first step. */
  visit?: Visit;
  /** How many visits the walk has shown: the envelope of each visit is a new one. */
  count: number;
  /** The envelope flies in (a step forward) or is put in place (a step back). */
  flies: boolean;
  states: Map<string, string>;
  onOpen: (message: PageMessage) => void;
}

/** The participants as cards side by side, the message of the visit as an envelope between them, or its note. */
export function Stage({ sequence, visit, count, flies, states, onOpen }: StageProps) {
  const stage = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    const element = stage.current;
    if (!element) return;
    const observer = new ResizeObserver(([entry]) => setWidth(entry?.contentRect.width ?? 0));
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  const ids = sequence.participants.map((participant) => participant.id);
  const column = width / Math.max(ids.length, 1);
  const centerOf = (id: string) => (ids.indexOf(id) + 0.5) * column;
  const step = visit?.step;
  const from = step?.kind === "message" ? step.from : undefined;
  const to = step?.kind === "message" ? step.to : undefined;
  const noted = step?.kind === "note" ? step.over : [];
  return (
    <div className="stage" ref={stage}>
      <div className={`stage-cast ${sequence.boxes.length > 0 ? "stage-cast-boxed" : ""}`}>
        {sequence.boxes.map((box) => {
          const indexes = box.participants.map((id) => ids.indexOf(id)).filter((index) => index >= 0);
          const first = Math.min(...indexes);
          const span = Math.max(...indexes) - first + 1;
          const style = { left: `${(first / ids.length) * 100}%`, width: `${(span / ids.length) * 100}%` };
          return (
            <div className="stage-box" style={style} key={box.participants.join(" ")}>
              <span className="stage-box-name">{box.name}</span>
            </div>
          );
        })}
        <div className="stage-cards" style={{ "--cards": ids.length } as CSSProperties}>
          {sequence.participants.map((participant) => {
            const roles = [
              ...(participant.id === from ? ["stage-card-from"] : []),
              ...(participant.id === to ? ["stage-card-to"] : []),
              ...(noted.includes(participant.id) ? ["stage-card-noted"] : []),
            ];
            const state = states.get(participant.id);
            return (
              <div className={["stage-card", ...roles].join(" ")} key={participant.id}>
                <span className="stage-card-name">{participant.name}</span>
                {state !== undefined && <span className="stage-badge">{state}</span>}
              </div>
            );
          })}
        </div>
      </div>
      <div className="stage-lane">
        {width > 0 && step?.kind === "message" && (
          <Envelope
            key={count}
            message={step}
            from={centerOf(step.from)}
            to={centerOf(step.to)}
            width={width}
            column={column}
            flies={flies}
            onOpen={onOpen}
          />
        )}
        {width > 0 && step?.kind === "note" && (
          <Note key={count} text={step.text} centers={step.over.map(centerOf)} width={width} column={column} />
        )}
      </div>
    </div>
  );
}

interface EnvelopeProps {
  message: PageMessage;
  from: number;
  to: number;
  width: number;
  column: number;
  flies: boolean;
  onOpen: (message: PageMessage) => void;
}

function Envelope({ message, from, to, width, column, flies, onOpen }: EnvelopeProps) {
  const envelope = useRef<HTMLDivElement>(null);
  const flown = useRef(false);
  const size = Math.min(width, Math.max(200, Math.min(300, column * 1.4)));
  const leftOf = (center: number) => Math.min(Math.max(center - size / 2, 0), width - size);
  const [start, left] = [leftOf(from), leftOf(to)];
  const self = from === to;
  useLayoutEffect(() => {
    // An envelope flies once, when it is put on the stage; a change of the stage's width only moves it.
    if (flown.current || !envelope.current) return;
    flown.current = true;
    if (flies) flight(envelope.current, start - left, self);
  }, [flies, start, left, self]);
  const trail = { left: Math.min(from, to), width: Math.abs(to - from) };
  const className = ["stage-envelope", ...(message.reply ? ["stage-envelope-reply"] : [])].join(" ");
  return (
    <>
      {self ? (
        <span className="stage-trail-self" style={{ left: from }} aria-hidden>
          ↻
        </span>
      ) : (
        <span className={`stage-trail ${to < from ? "stage-trail-back" : ""}`} style={trail} aria-hidden />
      )}
      <div className="stage-envelope-at" style={{ left, width: size }} ref={envelope}>
        {message.opens === undefined ? (
          <div className={className}>{message.text}</div>
        ) : (
          <button type="button" className={`${className} stage-envelope-opens`} onClick={() => onOpen(message)}>
            {message.text}
            <span className="stage-envelope-open">開く ▸</span>
          </button>
        )}
      </div>
    </>
  );
}

interface NoteProps {
  text: string;
  /** The centers of the cards the note is over. */
  centers: number[];
  width: number;
  column: number;
}

function Note({ text, centers, width, column }: NoteProps) {
  const span = Math.max(...centers) - Math.min(...centers) + column;
  const size = Math.min(width, Math.max(220, span - 16));
  const center = (Math.max(...centers) + Math.min(...centers)) / 2;
  const left = Math.min(Math.max(center - size / 2, 0), width - size);
  return (
    <div className="stage-note" style={{ left, width: size }}>
      {text}
    </div>
  );
}
