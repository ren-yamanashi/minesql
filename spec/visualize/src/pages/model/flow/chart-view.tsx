import { type MouseEvent, Suspense, use, useCallback, useMemo, useState } from "react";
import { useMap } from "../../../map/use-map";
import { type Box, fit, type Size, type View, visible } from "../../../map/view";
import type { Entry } from "../entries";
import { chartOf, type Flow } from "./chart";
import { LINE_HEIGHT, place, type Placed, type PlacedArrow, type PlacedNode } from "./layout";
import { countBelow, LEAST_READABLE, lowerView, openingScale, openingView, wholeView } from "./opening";
import { StepDetails } from "./step-details";
import "./flow.css";

const BUTTON_STEP = 1.6;
const MOST_SCALE = 2;
/** The room around the chart, so that its outermost lines do not lie on the edge of the window. */
const MARGIN = 16;

// Made once for each flow, since a promise made while rendering would be a new one at each render
const placing = new WeakMap<Flow, Promise<Placed>>();

function placedOf(flow: Flow): Promise<Placed> {
  const made = placing.get(flow) ?? place(chartOf(flow));
  placing.set(flow, made);
  return made;
}

function StepView({ placed, isChosen, onChoose }: { placed: PlacedNode; isChosen: boolean; onChoose: () => void }) {
  const { node, lines, x, y, width, height } = placed;
  const middle = { x: x + width / 2, y: y + height / 2 };
  const top = middle.y - ((lines.length - 1) * LINE_HEIGHT) / 2;
  const showDetails = (event: MouseEvent) => {
    // The details of the step come in place of the menu of the browser
    event.preventDefault();
    onChoose();
  };
  return (
    <g className={`flow-step is-${node.shape} ${isChosen ? "is-chosen" : ""}`} onContextMenu={showDetails}>
      {node.shape === "diamond" ? (
        <polygon points={`${middle.x},${y} ${x + width},${middle.y} ${middle.x},${y + height} ${x},${middle.y}`} />
      ) : (
        <rect x={x} y={y} width={width} height={height} rx="4" />
      )}
      {lines.map((line, at) => (
        <text key={at} x={middle.x} y={top + at * LINE_HEIGHT}>
          {line}
        </text>
      ))}
    </g>
  );
}

function ArrowView({ placed: { points, label, arrow } }: { placed: PlacedArrow }) {
  return (
    <g className="flow-arrow">
      <path
        d={points.map(({ x, y }, at) => `${at === 0 ? "M" : "L"} ${x} ${y}`).join(" ")}
        markerEnd="url(#flow-tip)"
      />
      {label !== undefined && (
        <text x={label.x} y={label.y}>
          {arrow.label}
        </text>
      )}
    </g>
  );
}

type WindowProps = { flow: Flow; name: string; chosen?: string; onChoose: (step: string) => void };

function Window({ flow, name, chosen, onChoose }: WindowProps) {
  const placed = use(placedOf(flow));
  const world: Box = useMemo(
    () => ({ x: -MARGIN, y: -MARGIN, width: placed.width + 2 * MARGIN, height: placed.height + 2 * MARGIN }),
    [placed],
  );
  const [first] = placed.nodes;
  const start = first === undefined ? 0 : first.x + first.width / 2;
  const [shown, setShown] = useState<"opening" | "whole" | View>("opening");
  const targetOf = useCallback(
    (port: Size) => {
      if (shown === "whole") return wholeView(world, port);
      return shown === "opening" ? openingView(world, port, start) : shown;
    },
    [world, start, shown],
  );
  const limitsOf = useCallback(
    (_: View, port: Size): [number, number] => [Math.min(fit(world, port).scale, LEAST_READABLE), MOST_SCALE],
    [world],
  );
  // The chart is in the panel of the item, which a wheel over the chart must still scroll
  const { ref, port, view, zoom, flyBack, handlers } = useMap({ world, targetOf, limitsOf, wheelNeedsKey: true });
  const seen = port && view && visible(view, port);
  // The height of the window is a whole number of pixels, so the two scales differ a little even where all is shown
  const opensWhole = port !== undefined && wholeView(world, port).scale > 0.98 * openingScale(world, port.width);
  const below = seen === undefined ? 0 : countBelow(placed.nodes, seen);
  const show = (next: typeof shown) => {
    setShown(next);
    // The map does not fly by itself to a view that it left by the hand of the reader
    flyBack();
  };
  return (
    <>
      <div className="flow-buttons">
        {!opensWhole && (
          <>
            <button type="button" onClick={() => show("whole")}>
              全体を見る
            </button>
            <button type="button" onClick={() => show("opening")}>
              最初のステップへ
            </button>
          </>
        )}
        <button type="button" aria-label="拡大" onClick={() => zoom(BUTTON_STEP)}>
          ＋
        </button>
        <button type="button" aria-label="縮小" onClick={() => zoom(1 / BUTTON_STEP)}>
          −
        </button>
      </div>
      <div className="flow-frame">
        <div
          ref={ref}
          className="flow-window"
          // As high as the chart is when it opens, for a short flow to leave no empty room
          style={{ height: world.height * openingScale(world, port?.width ?? world.width) }}
          {...handlers}
        >
          <svg
            viewBox={seen && `${seen.x} ${seen.y} ${seen.width} ${seen.height}`}
            role="img"
            aria-label={`${name}の図`}
          >
            <defs>
              <marker
                id="flow-tip"
                viewBox="0 0 10 10"
                refX="9"
                refY="5"
                markerWidth="8"
                markerHeight="8"
                orient="auto"
              >
                <path d="M 0 1 L 9 5 L 0 9 Z" />
              </marker>
            </defs>
            {placed.arrows.map((arrow) => (
              <ArrowView key={arrow.arrow.id} placed={arrow} />
            ))}
            {placed.nodes.map((node) => (
              <StepView
                key={node.node.id}
                placed={node}
                isChosen={node.node.id === chosen}
                onChoose={() => onChoose(node.node.id)}
              />
            ))}
          </svg>
        </div>
        {port !== undefined && view !== undefined && below > 0 && (
          // Beside the window and not in it, or a press of the button would start a drag of the chart
          <div className="flow-more">
            <button type="button" onClick={() => show(lowerView(world, port, view))}>
              ↓ 図は下に続く (残り {below} ステップ)
            </button>
          </div>
        )}
      </div>
    </>
  );
}

/** The flowchart of a flow of the model, with the fields of the step that the reader chooses below it. */
export function FlowChart({ entry }: { entry: Entry }) {
  const [step, setStep] = useState<string>();
  const flow = entry.item as unknown as Flow;
  return (
    <section className="flow">
      <h3>流れの図</h3>
      {/* A boundary of its own, or the whole page would give way to the one of the site while the chart is placed */}
      <Suspense fallback={<div className="flow-window" />}>
        <Window flow={flow} name={entry.name} chosen={step} onChoose={setStep} />
      </Suspense>
      <p className="flow-hint">
        ⌘ か Ctrl
        を押しながらホイールを回すと、図を拡大、縮小できる。ステップを右クリックすると、そのステップの欄が下に出る
      </p>
      {step !== undefined && <StepDetails entry={entry} id={step} onClose={() => setStep(undefined)} />}
    </section>
  );
}
