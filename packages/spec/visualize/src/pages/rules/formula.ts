import type { Rule } from "./model";

export type Fraction = { over: string; under: string };

const DIVISION = " / ";
const ADDITIVE = [" + ", " − "];

/** The positions of the given operators that are outside every pair of parentheses. */
function topLevel(expression: string, operators: string[]): number[] {
  const positions: number[] = [];
  let depth = 0;
  for (let index = 0; index < expression.length; index++) {
    if (expression[index] === "(") depth++;
    if (expression[index] === ")") depth--;
    if (depth === 0 && operators.some((operator) => expression.startsWith(operator, index))) positions.push(index);
  }
  return positions;
}

function withoutOuterParentheses(expression: string): string {
  if (!expression.startsWith("(") || !expression.endsWith(")")) return expression;
  const inner = expression.slice(1, -1);
  let depth = 0;
  for (const character of inner) {
    if (character === "(") depth++;
    if (character === ")") depth--;
    if (depth < 0) return expression;
  }
  return inner;
}

/** The two sides of an expression that is one division as a whole, or undefined. */
export function fractionOf(expression: string): Fraction | undefined {
  const divisions = topLevel(expression, [DIVISION]);
  if (divisions.length !== 1 || topLevel(expression, ADDITIVE).length > 0) return undefined;
  return {
    over: withoutOuterParentheses(expression.slice(0, divisions[0])),
    under: withoutOuterParentheses(expression.slice(divisions[0] + DIVISION.length)),
  };
}

export type Piece = { text: string; rule?: string };

/** The name a formula is called by inside other expressions: "予約(n)" is written "予約(…)". */
const calledName = (name: string): string => name.replace(/\([^()]*\)$/, "");

/** The expression cut at the names of other formulas, longest name first, so that each name can be a link. */
export function piecesOf(expression: string, rules: readonly Rule[]): Piece[] {
  const names = rules
    .flatMap((rule) => (rule.shape === "formula" ? [{ name: calledName(rule.name), rule: rule.id }] : []))
    .sort((a, b) => b.name.length - a.name.length);
  const pieces: Piece[] = [];
  let index = 0;
  while (index < expression.length) {
    const found = names.find(({ name }) => expression.startsWith(name, index));
    if (found !== undefined) {
      pieces.push({ text: found.name, rule: found.rule });
      index += found.name.length;
      continue;
    }
    const last = pieces.at(-1);
    if (last === undefined || last.rule !== undefined) pieces.push({ text: expression[index] });
    else last.text += expression[index];
    index++;
  }
  return pieces;
}
