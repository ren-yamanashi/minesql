import { describe, expect, it } from "vite-plus/test";
import { parseSyntax } from "../../extract/syntax-model.ts";
import type { TextItem } from "../ui/diagram-text.ts";
import { syntaxText, type SyntaxWords } from "./syntax-text.ts";

const words: SyntaxWords = {
  oneOf: "One of:",
  inOrder: "In order:",
  optional: "May be left out:",
  repeat: "One or more times:",
  between: "Between two times:",
  word: "{text}",
  token: "{name} (token)",
  rule: "{name} (rule)",
};

/** The texts of the items, nested as lists. */
const texts = (items: TextItem[]): unknown[] =>
  items.map((item) => (item.children.length > 0 ? [item.text, texts(item.children)] : item.text));

describe("syntaxText", () => {
  it("reads the alternatives, the parts in order, the parts left out and the words, tokens and rules", () => {
    // GIVEN
    const [rule] = parseSyntax("a ::= END_OF_INPUT | simple_statement ';' END_OF_INPUT?", "m");

    // WHEN
    const items = syntaxText(rule as NonNullable<typeof rule>, words);

    // THEN
    expect(texts(items)).toEqual([
      [
        "One of:",
        [
          "END_OF_INPUT (token)",
          ["In order:", ["simple_statement (rule)", ";", ["May be left out:", ["END_OF_INPUT (token)"]]]],
        ],
      ],
    ]);
  });

  it("reads a repeat with what comes between two times, and a caption beside its name", () => {
    // GIVEN
    const [rule] = parseSyntax(`a ::= ident "名前" ( ',' ident "名前" )*`, "m");

    // WHEN
    const items = syntaxText(rule as NonNullable<typeof rule>, words);

    // THEN
    expect(texts(items)).toEqual([["One or more times:", ["ident (rule) (名前)", ["Between two times:", [","]]]]]);
  });

  it("gives each item a key of its own", () => {
    // GIVEN
    const [rule] = parseSyntax("a ::= ( b ',' )+ ( c | d )", "m");

    // WHEN
    const items = syntaxText(rule as NonNullable<typeof rule>, words);

    // THEN
    const keys = (found: TextItem[]): string[] => found.flatMap((item) => [item.key, ...keys(item.children)]);
    const all = keys(items);
    expect(new Set(all).size).toBe(all.length);
  });
});
