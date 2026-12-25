import type { LengthKind } from "./band";

export const kindTexts: Record<LengthKind, string> = {
  fixed: "固定長",
  variable: "可変長",
  empty: "長さが 0 の欄",
  unstated: "長さの記載がモデルに無い欄",
};

type Props = { kinds: Set<LengthKind>; conditional: boolean; notes: string[] };

/** Only the signs that the figure above it uses. */
export function Legend({ kinds, conditional, notes }: Props) {
  return (
    <div className="layouts-legend">
      <strong>凡例</strong>
      {(Object.keys(kindTexts) as LengthKind[])
        .filter((kind) => kinds.has(kind))
        .map((kind) => (
          <span key={kind}>
            <i className={`layouts-swatch layouts-kind-${kind}`} />
            {kindTexts[kind]}
          </span>
        ))}
      {conditional && (
        <span>
          <i className="layouts-when">条件つき</i>
          条件を満たすときだけ持つか書く欄
        </span>
      )}
      {notes.map((note) => (
        <span key={note}>{note}</span>
      ))}
    </div>
  );
}
