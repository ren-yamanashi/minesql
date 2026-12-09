import type { CSSProperties } from "react";
import { flowEnd, type TimelineFlow } from "../../extract/timeline-model.ts";
import { along, arrowHead, labelWidth, participantX, type Point } from "./timeline-layout.ts";
import {
  flightShare,
  type MessageStage,
  messageStage,
  noteShown,
  type TimelineEvent,
  type TimelinePosition,
} from "./timeline-walk.ts";

/** Where the times are drawn: the pixels for one unit of time, and the room above time 0. */
export interface TimelinePlace {
  scale: number;
  top: number;
}

interface TimelineColumnProps {
  flow: TimelineFlow;
  /** The place of the flow among the flows. */
  at: number;
  participants: string[];
  events: TimelineEvent[];
  position: TimelinePosition;
  width: number;
  height: number;
  place: TimelinePlace;
  /** The time has reached the flow's end. */
  ended: boolean;
  endWord: string;
}

/** A message as the column draws it: from its sender's line to its receiver's, as far as its tip has gone. */
interface Arrow {
  index: number;
  stage: MessageStage;
  from: Point;
  to: Point;
  tip: Point;
  strong: boolean;
}

const head = { length: 9, width: 8 };
/** A label stays clear of the heads of the arrows on the lines beside it, unless that leaves it too narrow. */
const room = { clear: head.length + 6, least: 112, edge: 4 };

/**
 * One flow's column: the participants' lifelines, each message an arrow from its sender's line at the time it is sent
 * to its receiver's line at the time it is received with its words halfway, each note at its time, and the line of the
 * flow's end. A message not sent yet is drawn faint and dashed, one on its way as far as it has gone, and the message
 * or the note of the event the playback stands at strong. The heads of the arrows and the points they leave from are
 * drawn over the words, so that a message's ends show where the column is too narrow to keep words off the lines.
 */
export function TimelineColumn(props: TimelineColumnProps) {
  const { flow, at, participants, events, position, width, height, place } = props;
  const y = (time: number) => place.top + time * place.scale;
  const x = (name: string) => participantX(participants.indexOf(name), participants.length, width);
  const current = events[position.shown - 1];
  const isCurrent = (note: boolean, index: number) =>
    current?.flow === at && current.index === index && (current.kind === "note") === note;
  const arrows = flow.messages.map((message, index): Arrow => {
    const stage = messageStage(events, position.shown, at, index);
    const from = { x: x(message.from), y: y(message.at) };
    const to = { x: x(message.to), y: y(message.at + message.takes) };
    const share = stage === "received" ? 1 : flightShare(message, position.time);
    return {
      index,
      stage,
      from,
      to,
      tip: along(from, to, share),
      strong: stage === "flying" || isCurrent(false, index),
    };
  });
  const sent = arrows.filter((arrow) => arrow.stage !== "upcoming");
  const end = y(flowEnd(flow));
  const placed = (ends: number[], top: number): CSSProperties => {
    const [low, high] = [Math.min(...ends), Math.max(...ends)];
    return { top, left: (low + high) / 2, maxWidth: labelWidth(low, high, width, room) };
  };
  const lifelines = participants.map(x);
  return (
    <>
      <svg className="timeline-lines" width={width} height={height}>
        {participants.map((name) => (
          <line key={name} className="timeline-lifeline" x1={x(name)} x2={x(name)} y1={0} y2={height} />
        ))}
        <line
          className={props.ended ? "timeline-end timeline-end-reached" : "timeline-end"}
          x1={0}
          x2={width}
          y1={end}
          y2={end}
        />
        {arrows.map(({ index, stage, from, to, tip, strong }) =>
          stage === "upcoming" ? (
            <line key={index} className="timeline-ghost" x1={from.x} y1={from.y} x2={to.x} y2={to.y} />
          ) : (
            <line key={index} className={arrowClass(strong)} x1={from.x} y1={from.y} x2={tip.x} y2={tip.y} />
          ),
        )}
      </svg>
      {flow.messages.map((message, index) => {
        const time = message.at + message.takes / 2;
        const state = labelState(arrows[index]?.stage !== "upcoming", isCurrent(false, index));
        return (
          <div
            key={`message ${index}`}
            className={`timeline-label timeline-${state}`}
            style={placed([x(message.from), x(message.to)], y(time))}
            data-flow={at}
            data-time={time}
          >
            {message.text}
          </div>
        );
      })}
      {flow.notes.map((note, index) => {
        const state = labelState(noteShown(events, position.shown, at, index), isCurrent(true, index));
        return (
          <div
            key={`note ${index}`}
            className={`timeline-note timeline-${state}`}
            style={placed(lifelines, y(note.at))}
            data-flow={at}
            data-time={note.at}
          >
            {note.text}
          </div>
        );
      })}
      <svg className="timeline-marks" width={width} height={height}>
        {sent.map(({ index, from, to, tip, strong }) => (
          <g key={index} className={arrowClass(strong)}>
            <circle cx={from.x} cy={from.y} r={2.5} />
            {/* A head longer than the arrow would stick out behind its sender's line. */}
            {Math.hypot(tip.x - from.x, tip.y - from.y) >= head.length && (
              <polygon points={arrowHead(from, to, tip, head.length, head.width)} />
            )}
          </g>
        ))}
      </svg>
      <span
        className={props.ended ? "timeline-end-word timeline-end-word-reached" : "timeline-end-word"}
        style={{ top: end }}
        data-flow={at}
        data-time={flowEnd(flow)}
        data-end
      >
        {props.endWord}
      </span>
    </>
  );
}

const arrowClass = (strong: boolean) => (strong ? "timeline-arrow timeline-arrow-strong" : "timeline-arrow");

function labelState(shown: boolean, current: boolean): "current" | "shown" | "upcoming" {
  if (current) return "current";
  return shown ? "shown" : "upcoming";
}
