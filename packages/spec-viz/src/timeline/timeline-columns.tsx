import { type CSSProperties, useLayoutEffect, useRef, useState } from "react";
import texts from "virtual:ui-texts";
import { flowEnd, flowLabels, type TimelineFlow } from "../../extract/timeline-model.ts";
import type { PageTimeline } from "../../site/timelines.ts";
import { scrollBehavior } from "../ui/motion.ts";
import { useViewport } from "../viewport/viewport.ts";
import { type MeasuredLabel, timeMargins, timeScale } from "./timeline-layout.ts";
import { TimelineColumn, type TimelinePlace } from "./timeline-column.tsx";
import type { TimelineEvent, TimelinePosition } from "./timeline-walk.ts";

/** The fewest pixels for one unit of time, the room between labels, and the least room at the drawing's edges. */
const leastScale = 64;
const labelGap = 6;
const edge = 8;

interface TimelineColumnsProps {
  timeline: PageTimeline;
  events: TimelineEvent[];
  position: TimelinePosition;
  /** The line of the current time is drawn: the playback has started and not reached its end. */
  now: boolean;
}

/**
 * The flows side by side, each a column under its title and its participants, on one axis of time running down: the
 * scale is the fewest pixels for a unit of time that keeps the labels of every column apart (measured as drawn), so
 * that every column puts a time at the same height. The line of the current time runs across every column.
 */
export function TimelineColumns({ timeline, events, position, now }: TimelineColumnsProps) {
  const bodies = useRef<HTMLDivElement>(null);
  const line = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  const narrow = useViewport() === "narrow";
  const [place, setPlace] = useState<TimelinePlace>({ scale: leastScale, top: edge });
  const last = Math.max(...timeline.flows.flatMap((flow) => flowLabels(flow).map((label) => label.time)));

  useLayoutEffect(() => {
    const column = bodies.current?.firstElementChild;
    if (!column) return;
    const observer = new ResizeObserver(([entry]) => setWidth(entry?.contentRect.width ?? 0));
    observer.observe(column);
    return () => observer.disconnect();
  }, []);

  const [height, setHeight] = useState(0);
  useLayoutEffect(() => {
    const element = bodies.current;
    if (!element || width === 0) return;
    const columns = timeline.flows.map((_, at) =>
      [...element.querySelectorAll<HTMLElement>(`[data-flow="${at}"][data-time]`)].map((label): MeasuredLabel => ({
        time: Number(label.dataset["time"]),
        height: measured(label),
      })),
    );
    const scale = timeScale(columns, labelGap, leastScale);
    const { top, bottom } = timeMargins(columns, scale, last, edge);
    setPlace((current) => (current.scale === scale && current.top === top ? current : { scale, top }));
    setHeight(Math.ceil(top + last * scale + bottom));
  }, [width, narrow, timeline, last]);

  const y = place.top + position.time * place.scale;
  useLayoutEffect(() => {
    const element = line.current;
    if (!element) return;
    const bar = element.closest(".flow")?.querySelector(".flow-bar")?.getBoundingClientRect().bottom ?? 0;
    const { top, bottom } = element.getBoundingClientRect();
    if (top < bar || bottom > innerHeight) element.scrollIntoView({ block: "center", behavior: scrollBehavior() });
  }, [position.shown]);

  const style = { "--timeline-flows": timeline.flows.length } as CSSProperties;
  return (
    <div className={narrow ? "timeline timeline-narrow" : "timeline"} style={style}>
      <div className="timeline-heads">
        {timeline.flows.map((flow) => (
          <Head key={flow.title} flow={flow} participants={timeline.participants} />
        ))}
      </div>
      <div className="timeline-bodies" ref={bodies} style={{ height: height || undefined }}>
        {timeline.flows.map((flow, at) => (
          <div className="timeline-body" key={flow.title}>
            {width > 0 && (
              <TimelineColumn
                flow={flow}
                at={at}
                participants={timeline.participants}
                events={events}
                position={position}
                width={width}
                height={height}
                place={place}
                ended={position.time >= flowEnd(flow) - 1e-9}
                endWord={texts.timeline.end}
              />
            )}
          </div>
        ))}
        {now && <div className="timeline-now" ref={line} style={{ top: y }} />}
      </div>
    </div>
  );
}

/**
 * How high a label stands: the mark of a flow's end sits below its line, so that room is kept on both sides of the
 * line for it.
 */
function measured(label: HTMLElement): number {
  return label.dataset["end"] === undefined ? label.offsetHeight : 2 * label.offsetHeight;
}

function Head({ flow, participants }: { flow: TimelineFlow; participants: string[] }) {
  return (
    <div className="timeline-head">
      <div className="timeline-title">{flow.title}</div>
      <div className="stage-cards" style={{ "--cards": participants.length } as CSSProperties}>
        {participants.map((name) => (
          <div className="stage-card" key={name}>
            <span className="stage-card-name">{name}</span>
          </div>
        ))}
      </div>
    </div>
  );
}
