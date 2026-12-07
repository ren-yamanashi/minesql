/**
 * A piece of a text as the page draws it: words, a line break the text writes (`\n`, a line break of the
 * specification's paragraph), or a place the line may break inside a word.
 */
export type TextPiece = { kind: "words"; text: string } | { kind: "line" } | { kind: "inWord" };

/**
 * The pieces of the text: a line may break after each `_`, so that a name of code (`schema_definition_cache`) fits a
 * narrow box, which the browser would not break otherwise.
 */
export function textPieces(text: string): TextPiece[] {
  return text
    .split("\n")
    .flatMap((line, index): TextPiece[] => [
      ...(index > 0 ? [{ kind: "line" } as const] : []),
      ...line
        .split(/(?<=_)(?=[^_])/)
        .flatMap((words, at): TextPiece[] => [
          ...(at > 0 ? [{ kind: "inWord" } as const] : []),
          ...(words === "" ? [] : [{ kind: "words", text: words } as const]),
        ]),
    ]);
}
