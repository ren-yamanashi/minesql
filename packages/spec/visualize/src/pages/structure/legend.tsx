import { frameBoxKinds, type Diagram } from "./diagram";
import { lineKinds, type LineEnd, type LineKind, type LineKindName } from "./relation-kinds";

const dashes: Record<LineKind["line"], string | undefined> = { solid: undefined, dashed: "6 4", dotted: "1.5 4" };

function Head({ head }: { head: LineEnd }) {
  if (head === "none") return null;
  return <path d={head === "vee" ? "M46,3 L56,8 L46,13 L50,8 Z" : "M46,3 L56,8 L46,13 Z"} fill="currentColor" />;
}

function Tail({ tail }: { tail: LineEnd }) {
  if (tail !== "diamond" && tail !== "odiamond") return null;
  const fill = tail === "diamond" ? "currentColor" : "var(--surface)";
  return <path d="M2,8 L9,3 L16,8 L9,13 Z" stroke="currentColor" strokeWidth="1.5" fill={fill} />;
}

export function LineSample({ kind }: { kind: LineKindName }) {
  const { line, tail, head, color } = lineKinds[kind];
  return (
    <svg className={`structure-sample structure-sample-${color}`} width="58" height="16" aria-hidden="true">
      <path d="M2,8 L50,8" stroke="currentColor" strokeWidth="2" strokeDasharray={dashes[line]} />
      <Tail tail={tail} />
      <Head head={head} />
    </svg>
  );
}

/** Explains only the kinds that the diagram has. */
export function Legend({ diagram }: { diagram: Diagram }) {
  const used = (Object.keys(lineKinds) as LineKindName[]).filter((name) =>
    diagram.lines.some((line) => line.kind === name),
  );
  return (
    <dl className="structure-legend" aria-label="凡例">
      {used.map((name) => (
        <div key={name}>
          <dt>
            <LineSample kind={name} />
            {lineKinds[name].label}
          </dt>
          <dd>{lineKinds[name].meaning}</dd>
        </div>
      ))}
      {frameBoxKinds(diagram).map(({ held, label, meaning }) => (
        <div key={label}>
          <dt>
            <span className="structure-legend-box" data-held={held} />
            {label}
          </dt>
          <dd>{meaning}</dd>
        </div>
      ))}
    </dl>
  );
}
