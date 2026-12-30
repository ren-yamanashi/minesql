// Finds the places of a source file where one small change breaks the logic, for break-simulation.ts.
import { parseSync } from "vite-plus";

/** One change of a source file: the characters from `from` to `to` are replaced with `text`. */
export type Break = { line: number; from: number; to: number; old: string; text: string };

type Node = { type: string; start: number; end: number; [field: string]: unknown };

const OPERATORS: Record<string, string> = {
  "<": "<=",
  "<=": "<",
  ">": ">=",
  ">=": ">",
  "===": "!==",
  "!==": "===",
  "+": "-",
  "-": "+",
  "*": "/",
  "/": "*",
  "%": "*",
  "&&": "||",
  "||": "&&",
};
const METHODS: Record<string, string> = {
  some: "every",
  every: "some",
  find: "findLast",
  findLast: "find",
  findIndex: "findLastIndex",
  findLastIndex: "findIndex",
  min: "max",
  max: "min",
  floor: "ceil",
  ceil: "floor",
};

/** The fields of a step that only the reader sees: the texts, and the parts of the picture to point at. */
const SHOWN = ["text", "note", "result", "focus", "title"];
const JAPANESE = /[\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Han}]/u;
/** The ID of a part of the model, which can hold Japanese as well (e.g. "rows.末尾のページ"). */
const PART = /^[a-z]+\./;

const isNode = (value: unknown): value is Node =>
  typeof value === "object" && value !== null && typeof (value as Node).type === "string";
const nodesIn = (value: unknown): Node[] =>
  Array.isArray(value) ? value.flatMap(nodesIn) : isNode(value) ? [value] : [];
const childrenOf = (node: Node): Node[] => Object.values(node).flatMap(nodesIn);
const nameOf = (value: unknown): string => (isNode(value) && typeof value.name === "string" ? value.name : "");
const isFunction = ({ type }: Node): boolean => /Function/.test(type);

const isSentence = (text: string): boolean => JAPANESE.test(text) && !PART.test(text);

/** Whether the value of the expression is a text for the reader, whichever branch it takes. */
function isText(node: unknown): boolean {
  if (!isNode(node)) return false;
  if (node.type === "ParenthesizedExpression") return isText(node.expression);
  if (node.type === "ConditionalExpression") return isText(node.consequent) && isText(node.alternate);
  if (node.type === "Literal") return typeof node.value === "string" && isSentence(node.value);
  if (node.type !== "TemplateLiteral") return false;
  return isSentence(nodesIn(node.quasis).reduce((all, { value }) => all + (value as { raw: string }).raw, ""));
}

const returnsOf = (node: Node): unknown[] =>
  node.type === "ReturnStatement"
    ? [node.argument]
    : childrenOf(node)
        .filter((child) => !isFunction(child))
        .flatMap(returnsOf);

const holds = (node: Node, type: string): boolean =>
  node.type === type || childrenOf(node).some((child) => holds(child, type));

/** A function that also does something (e.g. changes the state and returns what it did) makes more than a text. */
function makesText(node: Node): boolean {
  if (!isNode(node.body)) return false;
  if (node.body.type !== "BlockStatement") return isText(node.body);
  if (holds(node.body, "ExpressionStatement")) return false;
  const returns = returnsOf(node.body);
  return returns.length > 0 && returns.every(isText);
}

/** Whether the code only serves the reader, or only stops a call that the code never makes. */
function isLeftOut(node: Node): boolean {
  if (/^(TSType|TSInterface|ImportDeclaration)/.test(node.type) || isText(node)) return true;
  if (node.type === "Property") return SHOWN.includes(nameOf(node.key));
  if (isFunction(node)) return makesText(node);
  if (node.type === "ExpressionStatement" && isNode(node.expression)) {
    const { type, left } = node.expression;
    return type === "AssignmentExpression" && isNode(left) && SHOWN.includes(nameOf(left.property));
  }
  // The call in a condition can do something that the simulation needs
  if (node.type !== "IfStatement" || holds(node.test as Node, "CallExpression")) return false;
  const body = node.consequent as Node;
  const [first] = body.type === "BlockStatement" ? nodesIn(body.body) : [body];
  return first?.type === "ThrowStatement" && !node.alternate;
}

type Change = { from: number; to: number; text: string };

const isString = (node: unknown): boolean =>
  isNode(node) && (node.type === "TemplateLiteral" || (node.type === "Literal" && typeof node.value === "string"));

function changesOf(node: Node, code: string): Change[] {
  const { start, end } = node;
  const replace = (text: string, from = start, to = end): Change[] => [{ from, to, text }];
  switch (node.type) {
    case "IfStatement":
    case "ConditionalExpression": {
      const test = node.test as Node;
      return ["true", "false"].flatMap((text) => replace(text, test.start, test.end));
    }
    case "BinaryExpression":
    case "LogicalExpression": {
      const operator = node.operator as string;
      if (OPERATORS[operator] === undefined || isString(node.left) || isString(node.right)) return [];
      const at = code.indexOf(operator, (node.left as Node).end);
      return replace(OPERATORS[operator], at, at + operator.length);
    }
    case "UnaryExpression":
      return node.operator === "!" ? replace("!!", start, start + 1) : [];
    case "ExpressionStatement":
      return replace(";");
    case "SwitchCase": {
      const body = nodesIn(node.consequent);
      return node.test && body.length > 0 ? replace("break;", body[0].start, body[body.length - 1].end) : [];
    }
    case "Literal":
      if (typeof node.value === "number") return replace(String(node.value + 1));
      return typeof node.value === "boolean" ? replace(String(!node.value)) : [];
    case "MemberExpression": {
      const property = node.property as Node;
      const other = node.computed ? undefined : METHODS[nameOf(property)];
      return other === undefined ? [] : replace(other, property.start, property.end);
    }
    case "CallExpression": {
      const { property, object } = node.callee as Node;
      if (nameOf(property) !== "filter") return [];
      const after = (object as Node).end;
      return replace("", after + code.slice(after).search(/\S/));
    }
    case "ArrayExpression":
      return nodesIn(node.elements)
        .filter(({ type, argument }) => type === "SpreadElement" && (argument as Node).type !== "Identifier")
        .flatMap((element) => replace("...[]", element.start, element.end));
    default:
      return [];
  }
}

/** The lines that hold nothing but what is left out, so that a change of a text breaks no statement around it. */
function linesLeftOut(node: Node, code: string): number[] {
  if (!isLeftOut(node)) return childrenOf(node).flatMap((child) => linesLeftOut(child, code));
  const before = code.slice(0, node.start).split("\n");
  const [after] = code.slice(node.end).split("\n");
  if (before[before.length - 1].trim() !== "" || !/^[\s,;)]*$/.test(after)) return [];
  return code
    .slice(node.start, node.end)
    .split("\n")
    .map((_, at) => before.length + at);
}

/** The breaks of the code that replace something on a line for which `isChosen` holds. */
export function breaksOf(file: string, code: string, isChosen: (line: number) => boolean = () => true): Break[] {
  const { program, errors } = parseSync(file, code);
  if (errors.length > 0) throw new Error(`${file}: ${errors[0].message}`);
  const visit = (node: Node): Change[] =>
    isLeftOut(node) ? [] : [...changesOf(node, code), ...childrenOf(node).flatMap(visit)];
  const root = program as unknown as Node;
  const leftOut = new Set(linesLeftOut(root, code));
  const isReached = ({ line, old }: Break): boolean =>
    old.split("\n").some((_, at) => isChosen(line + at) && !leftOut.has(line + at));
  return visit(root)
    .map(({ from, to, text }) => ({
      line: code.slice(0, from).split("\n").length,
      from,
      to,
      old: code.slice(from, to),
      text,
    }))
    .filter((one) => one.old !== one.text && isReached(one))
    .filter((one) => parseSync(file, broken(code, one)).errors.length === 0)
    .sort((a, b) => a.from - b.from || a.to - b.to);
}

export const broken = (code: string, { from, to, text }: Break): string => code.slice(0, from) + text + code.slice(to);

/** The lines of each file that `git diff --unified=0` shows as added or changed. */
export function changedLines(diff: string): Map<string, Set<number>> {
  const lines = new Map<string, Set<number>>();
  let current = new Set<number>();
  for (const line of diff.split("\n")) {
    const file = /^\+\+\+ b\/(.*)$/.exec(line);
    if (file !== null) lines.set(file[1], (current = new Set()));
    const hunk = /^@@ -\S+ \+(\d+)(?:,(\d+))? @@/.exec(line);
    if (hunk === null) continue;
    for (let at = 0; at < Number(hunk[2] ?? 1); at++) current.add(Number(hunk[1]) + at);
  }
  return lines;
}
