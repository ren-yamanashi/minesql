import type { RootContent } from "mdast";
import type { DocumentLines } from "../extract/model-flows.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { parseSyntax, type SyntaxRule, syntaxWords } from "../extract/syntax-model.ts";

/** A model of grammar rules of models/ as the page draws it: one syntax diagram per rule, under the title. */
export interface PageSyntax {
  /** The model's file (`parser/statement-entry.md`). */
  id: string;
  title: string;
  /** Orders the drawing among the page's diagrams, at the heading of the first section it is drawn from. */
  at: number;
  rules: SyntaxRule[];
  /** The rules the page draws a diagram of, in this drawing or another: a box of one of them leads to its diagram. */
  drawn: string[];
}

/**
 * The models of grammar rules among `models`, each with its title of `titles` (keyed by the model's file), placed at
 * the heading of the first section it is drawn from. Throws, listing every mismatch: a model without a title or a
 * title of no such model, a section that is not one of the page's documents, rules that cannot be read, a rule the
 * page draws twice, and a name, a word or a caption the text of the model's sections does not have.
 */
export function pageSyntax(
  models: ModelDiagram[],
  titles: Record<string, string> | undefined,
  documents: DocumentLines[],
  where: string,
): PageSyntax[] {
  const sections = documents.flatMap((document) =>
    document.sections.map((section) => ({ ...section, at: document.offset + section.line })),
  );
  const own = models.filter((model) => model.kind === "syntax");
  const errors = Object.keys(titles ?? {})
    .filter((id) => !own.some((model) => model.id === id))
    .map((id) => `${where} syntax: ${id} is not a model of grammar rules`);
  const read = own.flatMap((model) => {
    const at = `${where} syntax ${model.id}`;
    const title = titles?.[model.id];
    const from = model.from.map((id) => sections.find((section) => section.id === id));
    const failed = [
      ...(title === undefined ? [`${where} syntax: no title for ${model.id}`] : []),
      ...model.from
        .filter((_, index) => from[index] === undefined)
        .map((id) => `${at}: ${id} is not a section of the page`),
    ];
    let rules: SyntaxRule[] = [];
    try {
      rules = parseSyntax(model.source, `models/${model.id}`);
    } catch (error) {
      failed.push(error instanceof Error ? error.message : String(error));
    }
    const text = from.map((section) => (section ? nodesText(section.nodes) : "")).join("\n");
    failed.push(...absentWords(rules, text).map((word) => `${at}: ${word} is not in the text of its sections`));
    errors.push(...failed);
    if (failed.length > 0 || title === undefined) return [];
    return [{ id: model.id, title, at: from[0]?.at ?? 0, rules }];
  });
  const names = read.flatMap((drawing) => drawing.rules.map((rule) => rule.name));
  errors.push(
    ...[...new Set(names.filter((name, index) => names.indexOf(name) !== index))].map(
      (name) => `${where} syntax: the page draws the rule ${name} more than once`,
    ),
  );
  if (errors.length > 0) throw new Error(`the syntax diagrams cannot be drawn:\n${errors.join("\n")}`);
  return read.map((drawing) => ({ ...drawing, drawn: names }));
}

/**
 * The names, the words and the captions of the rules the text does not have: a name, or each part of a word between
 * spaces, as a whole word where it is letters and digits; a caption as it is.
 */
export function absentWords(rules: SyntaxRule[], text: string): string[] {
  const { names, words, captions } = syntaxWords(rules);
  const has = (word: string) => {
    if (!/^\w+$/.test(word)) return text.includes(word);
    return new RegExp(`(^|[^\\w])${word}([^\\w]|$)`).test(text);
  };
  return [
    ...names.filter((name) => !has(name)),
    ...words.filter((word) => !word.split(/\s+/).every(has)).map((word) => `'${word}'`),
    ...captions.filter((caption) => !text.includes(caption)).map((caption) => `"${caption}"`),
  ];
}

/** The text of the nodes as it reads: the words of their texts and code, without the marks of Markdown. */
export function nodesText(nodes: RootContent[]): string {
  return nodes
    .map((node) => {
      if ("value" in node && typeof node.value === "string") return node.value;
      return "children" in node ? nodesText(node.children as RootContent[]) : "";
    })
    .join(" ");
}
