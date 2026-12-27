import type { SVGProps } from "react";
import type { Line } from "./graph";

type Kind = Line["kind"];

const names: Record<Kind, string> = {
  inherits: "種類 (継承)",
  composes: "自分の部分として持つ",
  aggregates: "束ねる",
  references: "位置を持つ (指す)",
  uses: "使う",
};

const kinds = Object.keys(names) as Kind[];

/** The end of the line that UML marks for the kind of the relation. */
export function markersOf(kind: Kind): Pick<SVGProps<SVGPathElement>, "markerStart" | "markerEnd"> {
  const url = `url(#classes-${kind})`;
  return kind === "composes" || kind === "aggregates" ? { markerStart: url } : { markerEnd: url };
}

const DIAMOND = "M 1 6 L 9 1 L 17 6 L 9 11 Z";

const shapes: Record<Kind, { path: string; tip: number }> = {
  inherits: { path: "M 1 1 L 13 6 L 1 11 Z", tip: 13 },
  composes: { path: DIAMOND, tip: 1 },
  aggregates: { path: DIAMOND, tip: 1 },
  references: { path: "M 1 1 L 11 6 L 1 11", tip: 11 },
  uses: { path: "M 1 1 L 11 6 L 1 11", tip: 11 },
};

export function Markers() {
  return (
    <defs>
      {kinds.map((kind) => (
        <marker
          key={kind}
          id={`classes-${kind}`}
          className={`classes-marker is-${kind}`}
          viewBox="0 0 18 12"
          refX={shapes[kind].tip}
          refY="6"
          markerWidth="18"
          markerHeight="12"
          markerUnits="userSpaceOnUse"
          orient="auto"
        >
          <path d={shapes[kind].path} />
        </marker>
      ))}
    </defs>
  );
}

export function Legend() {
  return (
    <ul className="classes-legend">
      {kinds.map((kind) => (
        <li key={kind}>
          <svg width="52" height="14" aria-hidden="true">
            <g className={`classes-line is-${kind}`}>
              <path d="M 2 7 H 50" {...markersOf(kind)} />
            </g>
          </svg>
          {names[kind]}
        </li>
      ))}
    </ul>
  );
}
