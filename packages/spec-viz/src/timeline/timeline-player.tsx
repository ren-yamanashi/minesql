import { useEffect, useMemo, useRef, useState } from "react";
import texts from "virtual:ui-texts";
import type { PageTimeline } from "../../site/timelines.ts";
import { fill } from "../../site/ui-texts.ts";
import { pageChanged } from "../transition/zoom.ts";
import { DecorDrawing } from "../ui/decor.tsx";
import { Figure } from "../ui/figure.tsx";
import { flightMilliseconds } from "../ui/motion.ts";
import { PlayerBar } from "../ui/player-bar.tsx";
import { Heading } from "../ui/section.tsx";
import { TextAlternative } from "../ui/text-alternative.tsx";
import { TimelineColumns } from "./timeline-columns.tsx";
import { eventText, timelineText } from "./timeline-text.ts";
import { eventsBy, shownTime, type TimelinePosition, timelineEvents } from "./timeline-walk.ts";

/** How long the playback takes for one unit of time, the time a message takes one way. */
const unitMilliseconds = 1600;
const start: TimelinePosition = { shown: 0, time: 0 };
const words = texts.timeline;

/**
 * Flows of messages side by side on one axis of time, played with one set of the controls of the sequence diagrams:
 * playing moves the time down every column at once, and the steps back and forward move one event at a time, the
 * events of every column in the order of their times. Where nothing should move on its own, a step puts the time at its
 * event at once.
 */
export function TimelinePlayer({ timeline }: { timeline: PageTimeline }) {
  const [ready, setReady] = useState(false);
  const [position, setPosition] = useState(start);
  const [playing, setPlaying] = useState(false);
  const events = useMemo(() => timelineEvents(timeline.flows), [timeline]);
  const last = events.at(-1)?.time ?? 0;
  const ended = position.shown === events.length;
  const running = playing && !ended;
  const tween = useRef(0);

  useEffect(() => {
    let live = true;
    // Like the sequence diagrams, the playback starts only after the zoom from the overview has finished.
    void pageChanged().then(() => {
      if (live) setReady(true);
    });
    return () => {
      live = false;
      cancelAnimationFrame(tween.current);
    };
  }, []);

  useEffect(() => {
    if (!running) return;
    let frame = 0;
    let before: number | undefined;
    const tick = (now: number) => {
      const passed = before === undefined ? 0 : now - before;
      before = now;
      setPosition((current) => {
        const next = Math.min(current.time + passed / unitMilliseconds, last);
        return { time: next, shown: Math.max(current.shown, eventsBy(events, next)) };
      });
      frame = requestAnimationFrame(tick);
    };
    frame = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(frame);
  }, [running, events, last]);

  /** Shows the first `shown` events, moving the time to the last of them: at once, or over a short while. */
  const stepTo = (shown: number, moves: boolean) => {
    setPlaying(false);
    cancelAnimationFrame(tween.current);
    const from = position.time;
    const to = shownTime(events, shown);
    const duration = moves && to > from ? Math.min(flightMilliseconds(), (to - from) * unitMilliseconds) : 0;
    if (duration === 0) {
      setPosition({ shown, time: to });
      return;
    }
    const began = performance.now();
    setPosition({ shown, time: from });
    const tick = (now: number) => {
      const share = Math.min((now - began) / duration, 1);
      setPosition({ shown, time: share === 1 ? to : from + (to - from) * share });
      if (share < 1) tween.current = requestAnimationFrame(tick);
    };
    tween.current = requestAnimationFrame(tick);
  };

  const current = events[position.shown - 1];
  const status = ended
    ? texts.playback.ended
    : position.shown === 0
      ? ""
      : fill(words.event, { n: position.shown, count: events.length });
  const said =
    current && status !== "" ? fill(words.announce, { status, event: eventText(timeline, current, words) }) : status;
  return (
    <div className="flow timeline-flow">
      {timeline.title && <Heading className="flow-title">{timeline.title}</Heading>}
      <p className="timeline-hint">{words.hint}</p>
      <PlayerBar
        name={timeline.title || words.diagram}
        ready={ready}
        playing={running}
        ended={ended}
        canBack={position.shown > 0}
        canForward={position.shown < events.length}
        status={status}
        announcement={said}
        onPlay={() => {
          cancelAnimationFrame(tween.current);
          if (ended) setPosition(start);
          setPlaying(true);
        }}
        onPause={() => setPlaying(false)}
        onBack={() => stepTo(position.shown - 1, false)}
        onForward={() => stepTo(position.shown + 1, true)}
      />
      <Figure name={timeline.title ? fill(words.figure, { title: timeline.title }) : words.diagram}>
        <TextAlternative groups={timelineText(timeline, words)} />
        <DecorDrawing>
          <TimelineColumns
            timeline={timeline}
            events={events}
            position={position}
            now={(running || position.shown > 0) && !ended}
          />
        </DecorDrawing>
      </Figure>
    </div>
  );
}
