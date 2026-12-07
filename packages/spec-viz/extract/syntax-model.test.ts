import { describe, expect, it } from "vite-plus/test";
import { parseSyntax, syntaxWords } from "./syntax-model.ts";

describe("parseSyntax", () => {
  it("reads rules with choices, sequences, words, kinds of tokens and rules", () => {
    // GIVEN
    const source = [
      "sql_statement ::= END_OF_INPUT",
      "                | simple_statement ';' END_OF_INPUT?",
      "simple_statement ::= select_stmt | begin_stmt",
    ].join("\n");

    // WHEN
    const rules = parseSyntax(source, "m");

    // THEN
    expect(rules).toEqual([
      {
        name: "sql_statement",
        body: {
          kind: "choice",
          options: [
            { kind: "token", name: "END_OF_INPUT" },
            {
              kind: "sequence",
              items: [
                { kind: "rule", name: "simple_statement" },
                { kind: "word", text: ";" },
                { kind: "optional", item: { kind: "token", name: "END_OF_INPUT" } },
              ],
            },
          ],
        },
      },
      {
        name: "simple_statement",
        body: {
          kind: "choice",
          options: [
            { kind: "rule", name: "select_stmt" },
            { kind: "rule", name: "begin_stmt" },
          ],
        },
      },
    ]);
  });

  it("reads groups, repeats and captions, and a name with a small letter as a rule", () => {
    // GIVEN
    const source = `table_wild ::= ident "スキーマ名" ( ',' NUM_literal )* 'A B'+`;

    // WHEN
    const [rule] = parseSyntax(source, "m");

    // THEN
    expect(rule?.body).toEqual({
      kind: "sequence",
      items: [
        { kind: "rule", name: "ident", caption: "スキーマ名" },
        {
          kind: "repeat",
          min: 0,
          item: {
            kind: "sequence",
            items: [
              { kind: "word", text: "," },
              { kind: "rule", name: "NUM_literal" },
            ],
          },
        },
        { kind: "repeat", min: 1, item: { kind: "word", text: "A B" } },
      ],
    });
  });

  it("reads marks after marks as nested parts", () => {
    // GIVEN
    const source = "a ::= ( 'X' )?*";

    // WHEN
    const [rule] = parseSyntax(source, "m");

    // THEN
    expect(rule?.body).toEqual({
      kind: "repeat",
      min: 0,
      item: { kind: "optional", item: { kind: "word", text: "X" } },
    });
  });

  it.each([
    ["a rule written twice", "a ::= 'x'\na ::= 'y'", "m: the rule a is written twice"],
    ["an empty alternative", "a ::= 'x' |", "m: expected a part, found the end"],
    ["an empty group", "a ::= ( )", "m: expected a part, found ')'"],
    ["a group left open", "a ::= ( 'x'", "m: expected ')', found the end"],
    ["a text before the first rule", "'x' a ::= b", "m: expected a rule (name ::=), found 'x'"],
    ["a mark in place of a part", "a ::= ?", "m: expected a word, a name or '(', found '?'"],
    ["an empty word", "a ::= ''", "m: an empty word ''"],
    ["a caption after a word", `a ::= 'x' "y"`, `m: a caption "y" not after a name`],
    ["a character of no lexeme", "a ::= b; c", `m: cannot read the text from "; c"`],
    ["no rule", " ", "m: no rule"],
  ])("throws on %s", (_, source, message) => {
    // GIVEN: source

    // WHEN
    const read = () => parseSyntax(source, "m");

    // THEN
    expect(read).toThrow(message);
  });
});

describe("syntaxWords", () => {
  it("lists the names, the words and the captions of the rules once each", () => {
    // GIVEN
    const rules = parseSyntax(`a ::= b "名前" ';' ( C | b )? ';'+`, "m");

    // WHEN
    const words = syntaxWords(rules);

    // THEN
    expect(words).toEqual({ names: ["a", "b", "C"], words: [";"], captions: ["名前"] });
  });
});
