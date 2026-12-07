import type { FormulaTexts } from "../c4/texts-yaml-parts.ts";
import type { CoverageSection } from "../extract/coverage-sections.ts";
import { partStarting } from "../extract/part-lines.ts";

/** A formula read into its calls, sums and names: `SHA256(a + b)` is a call of SHA256 on the sum of a and b. */
export type Term =
  | { kind: "name"; name: string }
  | { kind: "call"; name: string; args: Term[] }
  | { kind: "sum"; terms: Term[] };

/** A run of a formula as the page writes it; `shared` when it is the other formula of the item. */
export interface FormulaPiece {
  text: string;
  shared: boolean;
}

/** The two formulas of an item of a section, each with the name the item gives it. */
export interface PageFormula {
  id: string;
  title: string;
  at: number;
  /** The item, as the specification writes it (Markdown). */
  item: string;
  /** The first formula, with the second marked where it is a part of the first, and the second. */
  formulas: [{ name: string; pieces: FormulaPiece[] }, { name: string; pieces: FormulaPiece[] }];
}

/** Reads a formula of calls (`F(a, b)`), sums (`a + b`) and names; undefined when it is not one. */
export function readFormula(text: string): Term | undefined {
  const tokens = text.match(/[A-Za-z_][\w]*|[(),+]|\S/g) ?? [];
  let at = 0;
  const sum = (): Term | undefined => {
    const terms: Term[] = [];
    for (;;) {
      const term = call();
      if (!term) return undefined;
      terms.push(term);
      if (tokens[at] !== "+") break;
      at += 1;
    }
    return terms.length === 1 ? terms[0] : { kind: "sum", terms };
  };
  const call = (): Term | undefined => {
    const name = tokens[at];
    if (name === undefined || !/^[A-Za-z_]\w*$/.test(name)) return undefined;
    at += 1;
    if (tokens[at] !== "(") return { kind: "name", name };
    at += 1;
    const args: Term[] = [];
    for (;;) {
      const arg = sum();
      if (!arg) return undefined;
      args.push(arg);
      if (tokens[at] === ")") break;
      if (tokens[at] !== ",") return undefined;
      at += 1;
    }
    at += 1;
    return { kind: "call", name, args };
  };
  const read = sum();
  return read && at === tokens.length ? read : undefined;
}

/** The formula as the page writes it: `F(a, b)`, `a + b`. */
export function writeFormula(term: Term): string {
  if (term.kind === "name") return term.name;
  if (term.kind === "sum") return term.terms.map(writeFormula).join(" + ");
  return `${term.name}(${term.args.map(writeFormula).join(", ")})`;
}

/** The formula written in pieces, the parts of it that are `shared` (written the same) in pieces of their own. */
export function formulaPieces(term: Term, shared: string): FormulaPiece[] {
  const pieces: FormulaPiece[] = [];
  const put = (text: string, isShared = false) => {
    const last = pieces.at(-1);
    if (last && !last.shared && !isShared) last.text += text;
    else pieces.push({ text, shared: isShared });
  };
  const visit = (part: Term) => {
    if (writeFormula(part) === shared) return put(shared, true);
    if (part.kind === "name") return put(part.name);
    if (part.kind === "sum") {
      return part.terms.forEach((inner, index) => {
        if (index > 0) put(" + ");
        visit(inner);
      });
    }
    put(`${part.name}(`);
    part.args.forEach((arg, index) => {
      if (index > 0) put(", ");
      visit(arg);
    });
    put(")");
  };
  visit(term);
  return pieces;
}

/**
 * The formulas of the item of the section that starts with the texts' `item`: its two code spans that read as formulas
 * with calls or sums, the second marked where it is a part of the first. Why it cannot be drawn: no one such item, not
 * two such code spans, a name the item does not write, or the second formula not a part of the first.
 */
export function pageFormula(
  section: CoverageSection,
  texts: FormulaTexts,
  offset: number,
): PageFormula | { errors: string[] } {
  const part = partStarting(section, texts.item);
  if (!part) return { errors: [`no one item starts with ${texts.item}`] };
  // A code span of a bare name (`SHA256_MEMORY`) is a name of a thing, not a formula.
  const terms = [...part.text.matchAll(/`([^`]+)`/g)].flatMap((match) => {
    const term = readFormula(match[1] ?? "");
    return term && term.kind !== "name" ? [term] : [];
  });
  const [first, second] = terms;
  if (terms.length !== 2 || !first || !second) return { errors: ["the item does not have two formulas"] };
  const shared = writeFormula(second);
  const pieces = formulaPieces(first, shared);
  const errors = [
    ...texts.names.filter((name) => !part.text.includes(name)).map((name) => `the item does not write ${name}`),
    ...(pieces.some((piece) => piece.shared) ? [] : [`${shared} is not a part of ${writeFormula(first)}`]),
  ];
  if (errors.length > 0) return { errors };
  const [firstName, secondName] = texts.names;
  return {
    id: `${section.id} (formula)`,
    title: texts.title,
    at: offset + part.line,
    item: part.text,
    formulas: [
      { name: firstName, pieces },
      { name: secondName, pieces: [{ text: shared, shared: true }] },
    ],
  };
}
