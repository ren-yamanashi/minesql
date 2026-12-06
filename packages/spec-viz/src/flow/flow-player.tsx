import { useEffect, useRef, useState } from "react";
import type { PageFlow } from "../../site/flows.ts";
import { markFlowchart } from "./mermaid-svg.ts";
import { useMermaid } from "./use-mermaid.ts";
import { litBy, nextOptions, type Option, type Step } from "./walk.ts";
import texts from "virtual:ui-texts";
import { fill } from "../../site/ui-texts.ts";

const words = texts.playback;

/** How long the playback stays on a step. */
const stepMilliseconds = 1100;

/** A flowchart of the specification, drawn as it is, with the controls that light its steps one by one. */
export function FlowPlayer({ flow }: { flow: PageFlow }) {
  const canvas = useRef<HTMLDivElement>(null);
  const { drawn, failed } = useMermaid(flow.source, canvas);
  const [path, setPath] = useState<Step[]>([]);
  const [playing, setPlaying] = useState(false);
  const [previewed, setPreviewed] = useState<Option>();

  const options = nextOptions(flow, path);
  const branching = options.length > 1;
  const ended = path.length > 0 && options.length === 0;

  useEffect(() => {
    const svg = canvas.current?.querySelector("svg");
    if (drawn === 0 || !svg) return;
    const shown = previewed ? [previewed] : branching ? options : [];
    markFlowchart(
      svg,
      litBy(path),
      shown.map((option) => option.step),
    );
  });

  useEffect(() => {
    const current = canvas.current?.querySelector(".node.flow-current");
    const bar = canvas.current?.parentElement?.querySelector(".flow-bar");
    if (!current || !bar) return;
    const { top, bottom } = current.getBoundingClientRect();
    if (top < bar.getBoundingClientRect().bottom || bottom > window.innerHeight) {
      current.scrollIntoView({ block: "center", behavior: "smooth" });
    }
  }, [path]);

  const running = playing && !ended;
  useEffect(() => {
    if (!running || branching) return;
    const timer = setTimeout(() => {
      const [only] = nextOptions(flow, path);
      if (only) setPath((steps) => [...steps, only.step]);
    }, stepMilliseconds);
    return () => clearTimeout(timer);
  }, [running, branching, flow, path]);

  const choose = (option: Option) => {
    setPreviewed(undefined);
    setPath((steps) => [...steps, option.step]);
  };
  const play = () => {
    if (ended) setPath([]);
    setPlaying(true);
  };

  return (
    <div className="flow">
      {flow.title && <h4 className="flow-title">{flow.title}</h4>}
      <div className="flow-bar">
        <fieldset className="flow-controls" aria-label={fill(words.controls, { title: flow.title || words.flowchart })}>
          {running ? (
            <button type="button" className="flow-button" onClick={() => setPlaying(false)}>
              {words.pause}
            </button>
          ) : (
            <button type="button" className="flow-button" onClick={play} disabled={drawn === 0}>
              {ended ? words.replay : words.play}
            </button>
          )}
          <button
            type="button"
            className="flow-button"
            onClick={() => {
              setPlaying(false);
              setPath((steps) => steps.slice(0, -1));
            }}
            disabled={path.length === 0}
          >
            {words.back}
          </button>
          <button
            type="button"
            className="flow-button"
            onClick={() => {
              setPlaying(false);
              if (options[0]) choose(options[0]);
            }}
            disabled={drawn === 0 || options.length !== 1}
          >
            {words.forward}
          </button>
          <span className="flow-status" aria-live="polite">
            {status(path.length, branching, ended)}
          </span>
        </fieldset>
        {branching && (
          <fieldset className="flow-options" aria-label={words.options}>
            {options.map((option) => (
              <button
                key={`${option.step.arrow ?? ""} ${option.step.vertex}`}
                type="button"
                className="flow-option-button"
                onClick={() => choose(option)}
                onMouseEnter={() => setPreviewed(option)}
                onMouseLeave={() => setPreviewed(undefined)}
                onFocus={() => setPreviewed(option)}
                onBlur={() => setPreviewed(undefined)}
              >
                {option.label}
              </button>
            ))}
          </fieldset>
        )}
      </div>
      {failed !== undefined ? (
        <p className="flow-failed">
          {fill(words.failed, { reason: failed instanceof Error ? failed.message : String(failed) })}
        </p>
      ) : (
        <div className="flow-canvas" ref={canvas} />
      )}
    </div>
  );
}

function status(steps: number, branching: boolean, ended: boolean): string {
  if (ended) return words.ended;
  const at = fill(words.process, { n: steps });
  if (branching) return steps === 0 ? words.chooseStart : fill(words.waiting, { at });
  return steps === 0 ? "" : at;
}
