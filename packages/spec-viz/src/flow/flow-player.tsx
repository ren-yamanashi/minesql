import { useEffect, useRef, useState } from "react";
import type { PageFlow } from "../../site/flows.ts";
import { pageChanged } from "../transition/zoom.ts";
import { markFlowchart, renderFlowchart } from "./mermaid-svg.ts";
import { litBy, nextOptions, type Option, type Step } from "./walk.ts";

/** How long the playback stays on a step. */
const stepMilliseconds = 1100;

/** A flowchart of the specification, drawn as it is, with the controls that light its steps one by one. */
export function FlowPlayer({ flow }: { flow: PageFlow }) {
  const canvas = useRef<HTMLDivElement>(null);
  const [drawn, setDrawn] = useState(false);
  const [failed, setFailed] = useState<string>();
  const [path, setPath] = useState<Step[]>([]);
  const [playing, setPlaying] = useState(false);
  const [previewed, setPreviewed] = useState<Option>();

  useEffect(() => {
    let live = true;
    // Loading and drawing mermaid during the zoom from the overview drops the zoom's frames.
    pageChanged()
      .then(() => (live ? renderFlowchart(flow.source) : undefined))
      .then(
        (svg) => {
          if (!live || svg === undefined || !canvas.current) return;
          canvas.current.innerHTML = svg;
          setDrawn(true);
        },
        (error: unknown) => {
          if (live) setFailed(error instanceof Error ? error.message : String(error));
        },
      );
    return () => {
      live = false;
    };
  }, [flow.source]);

  const options = nextOptions(flow, path);
  const branching = options.length > 1;
  const ended = path.length > 0 && options.length === 0;

  useEffect(() => {
    const svg = canvas.current?.querySelector("svg");
    if (!drawn || !svg) return;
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
        <fieldset className="flow-controls" aria-label={`${flow.title || "処理の流れ"}の再生`}>
          {running ? (
            <button type="button" className="flow-button" onClick={() => setPlaying(false)}>
              ⏸ 一時停止
            </button>
          ) : (
            <button type="button" className="flow-button" onClick={play} disabled={!drawn}>
              ▶ 再生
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
            ◀ 1 手戻る
          </button>
          <button
            type="button"
            className="flow-button"
            onClick={() => {
              setPlaying(false);
              if (options[0]) choose(options[0]);
            }}
            disabled={!drawn || options.length !== 1}
          >
            1 手進む ▶
          </button>
          <span className="flow-status" aria-live="polite">
            {status(path.length, branching, ended)}
          </span>
        </fieldset>
        {branching && (
          <fieldset className="flow-options" aria-label="進む先">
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
      {failed ? (
        <p className="flow-failed">図を描けませんでした: {failed}</p>
      ) : (
        <div className="flow-canvas" ref={canvas} />
      )}
    </div>
  );
}

function status(steps: number, branching: boolean, ended: boolean): string {
  if (ended) return `${steps} 手で終わり`;
  if (branching) return steps === 0 ? "始める所を選んでください" : `${steps} 手目: 進む先を選んでください`;
  return steps === 0 ? "" : `${steps} 手目`;
}
