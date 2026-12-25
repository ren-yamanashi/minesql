import type { Ref, Source } from "./structure-model";

/** The sections and the lines of the specification that an item of the model cites. */
export function sourceText(source: Source | Source[]): string {
  return [source]
    .flat()
    .map(({ section, lines }) => `「${section}」 ${lines.join("、")} 行`)
    .join(" / ");
}

// The schema gives the kinds of a ref no words, so a kind without a word here is shown as the model has it
const refKindLabels: Record<string, string | undefined> = { module: "モジュール", sdr: "決定の記録" };

export function refText({ kind, target }: Ref): string {
  return `${refKindLabels[kind] ?? kind}: ${target}`;
}

// The reasons in relation-kinds.ts cite lines of their own, which a reader would take for the source of the relation
export const REASON_CAPTION = "線の種類の理由 (見せ方の定義。モデルには無い)";
