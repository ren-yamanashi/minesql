import { use, useEffect, useRef, useState } from "react";
import type { PageFlow } from "../../site/flows.ts";
import { announcement } from "../ui/announcement.ts";
import { Figure } from "../ui/figure.tsx";
import { flowchartText } from "../ui/flowchart-text.ts";
import { scrollBehavior } from "../ui/motion.ts";
import { NavigateContext } from "../ui/navigate.ts";
import { PlayerBar } from "../ui/player-bar.tsx";
import { Heading } from "../ui/section.tsx";
import { TextAlternative } from "../ui/text-alternative.tsx";
import { useLit } from "../join/join-context.tsx";
import { type BoxPage, markBoxPages, markFaded, markFlowchart, markJoined } from "./mermaid-svg.ts";
import { useMermaid } from "./use-mermaid.ts";
import { litBy, nextOptions, type Option, plainText, type Step } from "./walk.ts";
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

  const joined = useLit(flow.id);
  const navigate = use(NavigateContext);
  useEffect(() => {
    const svg = canvas.current?.querySelector("svg");
    if (drawn === 0 || !svg) return;
    const shown = previewed ? [previewed] : branching ? options : [];
    markFlowchart(
      svg,
      litBy(path),
      shown.map((option) => option.step),
    );
    markJoined(svg, joined);
    if (flow.faded) markFaded(svg, flow.faded);
    if (flow.pages && navigate) markBoxPages(svg, boxPages(flow), navigate);
  });

  useEffect(() => {
    const current = canvas.current?.querySelector(".node.flow-current");
    const bar = canvas.current?.closest(".flow")?.querySelector(".flow-bar");
    if (!current || !bar) return;
    const { top, bottom } = current.getBoundingClientRect();
    if (top < bar.getBoundingClientRect().bottom || bottom > window.innerHeight) {
      current.scrollIntoView({ block: "center", behavior: scrollBehavior() });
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
  const shown = status(path.length, branching, ended);
  const at = path.at(-1);
  const label = at && flow.vertices.find((vertex) => vertex.id === at.vertex)?.label;

  return (
    <div className="flow" data-join={flow.id}>
      {flow.title && <Heading className="flow-title">{flow.title}</Heading>}
      <PlayerBar
        name={flow.title || words.flowchart}
        ready={drawn > 0}
        playing={running}
        ended={ended}
        canBack={path.length > 0}
        canForward={options.length === 1}
        status={shown}
        announcement={announcement(
          texts.announce,
          shown,
          label ? { template: "vertex", values: { label: plainText(label) } } : undefined,
        )}
        onPlay={() => {
          if (ended) setPath([]);
          setPlaying(true);
        }}
        onPause={() => setPlaying(false)}
        onBack={() => {
          setPlaying(false);
          setPath((steps) => steps.slice(0, -1));
        }}
        onForward={() => {
          setPlaying(false);
          if (options[0]) choose(options[0]);
        }}
        options={
          branching
            ? options.map((option) => ({
                key: `${option.step.arrow ?? ""} ${option.step.vertex}`,
                label: option.label,
                onChoose: () => choose(option),
                onPreview: (on: boolean) => setPreviewed(on ? option : undefined),
              }))
            : undefined
        }
      />
      {failed !== undefined ? (
        <p className="flow-failed">
          {fill(words.failed, { reason: failed instanceof Error ? failed.message : String(failed) })}
        </p>
      ) : (
        <Figure name={flow.title ? fill(texts.figure.flowchart, { title: flow.title }) : words.flowchart}>
          <TextAlternative groups={flowchartText(flow.vertices, flow.arrows, texts.flowchart)} />
          <div className="flow-canvas" ref={canvas} />
        </Figure>
      )}
      {flow.pages && <p className="flow-opens-hint">{words.opensPage}</p>}
    </div>
  );
}

/** The pages the boxes of the flowchart open, with the words that tell each box opens its page. */
function boxPages(flow: PageFlow): Record<string, BoxPage> {
  return Object.fromEntries(
    Object.entries(flow.pages ?? {}).map(([vertex, { path, title }]) => {
      const label = plainText(flow.vertices.find((one) => one.id === vertex)?.label ?? vertex);
      return [
        vertex,
        { path, label: fill(texts.diagram.opensView, { label, title }), title: fill(texts.chrome.child, { title }) },
      ];
    }),
  );
}

function status(steps: number, branching: boolean, ended: boolean): string {
  if (ended) return words.ended;
  const at = fill(words.process, { n: steps });
  if (branching) return steps === 0 ? words.chooseStart : fill(words.waiting, { at });
  return steps === 0 ? "" : at;
}
