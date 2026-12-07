import type { SyntaxRule } from "../../extract/syntax-model.ts";
import { fill } from "../../site/ui-texts.ts";
import type { TextItem } from "../ui/diagram-text.ts";
import { type Shape, shape } from "./syntax-layout.ts";

/** The words that read a syntax diagram (see texts/ui/controls.yaml `syntax`). */
export interface SyntaxWords {
  oneOf: string;
  inOrder: string;
  optional: string;
  repeat: string;
  between: string;
  word: string;
  token: string;
  rule: string;
}

/** The right side of a rule as items a screen reader reads in place of its diagram, from the left of the line. */
export function syntaxText(rule: SyntaxRule, words: SyntaxWords): TextItem[] {
  return items(shape(rule.body), words, "0");
}

function items(node: Shape, words: SyntaxWords, key: string): TextItem[] {
  const one = (text: string, children: TextItem[] = []): TextItem[] => [{ key, text, children }];
  const list = (parts: Shape[]) => parts.flatMap((part, index) => items(part, words, `${key}.${index}`));
  switch (node.kind) {
    case "word":
      return one(fill(words.word, { text: node.text }));
    case "token":
    case "rule": {
      const named = fill(node.kind === "token" ? words.token : words.rule, { name: node.name });
      return one(node.caption === undefined ? named : `${named} (${node.caption})`);
    }
    case "sequence":
      return one(words.inOrder, list(node.items));
    case "choice":
      return one(words.oneOf, list(node.options));
    case "optional":
      return one(words.optional, list([node.item]));
    case "loop": {
      const between = node.separator ? one(words.between, items(node.separator, words, `${key}.s`)) : [];
      return one(words.repeat, [...list([node.item]), ...between.map((item) => ({ ...item, key: `${key}.b` }))]);
    }
  }
}
