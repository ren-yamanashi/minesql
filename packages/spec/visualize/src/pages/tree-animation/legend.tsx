import type { ReactNode } from "react";
import type { MarkStyle } from "./tree-view";

const items: { label: string; picture: ReactNode; traceOnly?: boolean }[] = [
  {
    label: "レコード (数字はキー)",
    picture: (
      <g className="tree-animation-record">
        <rect x="3" y="2" width="26" height="16" />
      </g>
    ),
  },
  { label: "空き", picture: <rect className="tree-animation-slot" x="3" y="2" width="26" height="16" /> },
  {
    label: "子へのポインタ (下のノードへ)",
    picture: (
      <>
        <path className="tree-animation-line" d="M 16 1 V 14" />
        <path className="tree-animation-legend-tip" d="M 12 12 L 16 19 L 20 12 z" />
      </>
    ),
  },
  {
    label: "同じレベルの前後のつながり",
    picture: (
      <>
        <path className="tree-animation-line" d="M 5 10 H 27" />
        <path className="tree-animation-legend-tip" d="M 7 6 L 1 10 L 7 14 z M 25 6 L 31 10 L 25 14 z" />
      </>
    ),
  },
  {
    label: "この段で変わったもの",
    picture: (
      <g className="tree-animation-record is-changed">
        <rect x="3" y="2" width="26" height="16" />
      </g>
    ),
  },
  {
    label: "レコードを移した向き",
    traceOnly: true,
    picture: (
      <>
        <path className="tree-animation-move" d="M 2 10 H 22" />
        <path className="tree-animation-legend-tip is-changed" d="M 23 6 L 30 10 L 23 14 z" />
      </>
    ),
  },
  {
    label: "変わる前の跡",
    traceOnly: true,
    picture: (
      <text className="tree-animation-ghost" x="16" y="10">
        50
      </text>
    ),
  },
];

export function Legend({ markStyle }: { markStyle: MarkStyle }) {
  const shown = items.filter(({ traceOnly }) => markStyle === "trace" || traceOnly !== true);
  return (
    <ul className="tree-animation-legend" aria-label="凡例">
      {shown.map(({ label, picture }) => (
        <li key={label}>
          <svg width="32" height="20" aria-hidden="true">
            {picture}
          </svg>
          {label}
        </li>
      ))}
      <li>「最小」: どのキーよりも小さいとする</li>
    </ul>
  );
}
