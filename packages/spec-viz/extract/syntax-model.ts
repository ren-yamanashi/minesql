/**
 * A part of the right side of a grammar rule: a word or a symbol written as it is (`'SELECT'`, `';'`), a kind of
 * token (`END_OF_INPUT`), a rule (`simple_statement`, with an optional caption of what it stands for), parts one after
 * another, a choice of alternatives, a part that may be left out (`?`), or a part repeated (`*` for zero or more
 * times, `+` for one or more).
 */
export type SyntaxNode =
  | { kind: "word"; text: string }
  | { kind: "token"; name: string; caption?: string }
  | { kind: "rule"; name: string; caption?: string }
  | { kind: "sequence"; items: SyntaxNode[] }
  | { kind: "choice"; options: SyntaxNode[] }
  | { kind: "optional"; item: SyntaxNode }
  | { kind: "repeat"; item: SyntaxNode; min: 0 | 1 };

/** A grammar rule: its name and its right side. */
export interface SyntaxRule {
  name: string;
  body: SyntaxNode;
}

type Lexeme =
  | { kind: "name"; text: string }
  | { kind: "word"; text: string }
  | { kind: "caption"; text: string }
  | { kind: "mark"; text: "::=" | "|" | "(" | ")" | "?" | "*" | "+" };

/**
 * Reads the rules of a grammar written as EBNF: `rule ::= …`, `|` between alternatives, `( … )` around a group,
 * `?`, `*` and `+` after a part, `'…'` for a word or a symbol, a name without a small letter for a kind of token
 * (`END_OF_INPUT`), any other name for a rule, and `"…"` right after a name for its caption. Throws when the text is
 * not of this form or names a rule twice.
 */
export function parseSyntax(source: string, where: string): SyntaxRule[] {
  const lexemes = lex(source, where);
  let at = 0;
  const peek = (ahead = 0) => lexemes[at + ahead];
  const fail = (what: string): never => {
    const found = peek();
    throw new Error(`${where}: ${what}, found ${found ? `'${found.text}'` : "the end"}`);
  };
  const isMark = (text: string, ahead = 0) => {
    const found = peek(ahead);
    return found?.kind === "mark" && found.text === text;
  };
  const startsRule = () => peek()?.kind === "name" && isMark("::=", 1);

  const choice = (): SyntaxNode => {
    const options = [sequence()];
    while (isMark("|")) {
      at += 1;
      options.push(sequence());
    }
    return options.length === 1 ? (options[0] as SyntaxNode) : { kind: "choice", options };
  };
  const sequence = (): SyntaxNode => {
    const items: SyntaxNode[] = [];
    while (peek() && !startsRule() && !isMark("|") && !isMark(")")) items.push(item());
    if (items.length === 0) fail("expected a part");
    return items.length === 1 ? (items[0] as SyntaxNode) : { kind: "sequence", items };
  };
  const item = (): SyntaxNode => {
    let node = primary();
    for (;;) {
      if (isMark("?")) node = { kind: "optional", item: node };
      else if (isMark("*")) node = { kind: "repeat", item: node, min: 0 };
      else if (isMark("+")) node = { kind: "repeat", item: node, min: 1 };
      else return node;
      at += 1;
    }
  };
  const primary = (): SyntaxNode => {
    const found = peek();
    if (found?.kind === "word") {
      at += 1;
      return { kind: "word", text: found.text };
    }
    if (found?.kind === "name") {
      at += 1;
      const next = peek();
      const caption = next?.kind === "caption" ? next.text : undefined;
      if (caption !== undefined) at += 1;
      const kind = /[a-z]/.test(found.text) ? "rule" : "token";
      return { kind, name: found.text, ...(caption === undefined ? {} : { caption }) };
    }
    if (isMark("(")) {
      at += 1;
      const inner = choice();
      if (!isMark(")")) fail("expected ')'");
      at += 1;
      return inner;
    }
    return fail("expected a word, a name or '('");
  };

  const rules: SyntaxRule[] = [];
  while (peek()) {
    if (!startsRule()) fail("expected a rule (name ::=)");
    const name = (peek() as Lexeme).text;
    at += 2;
    if (rules.some((rule) => rule.name === name)) throw new Error(`${where}: the rule ${name} is written twice`);
    rules.push({ name, body: choice() });
  }
  if (rules.length === 0) throw new Error(`${where}: no rule`);
  return rules;
}

function lex(source: string, where: string): Lexeme[] {
  const lexemes: Lexeme[] = [];
  const pattern = /\s+|::=|[|()?*+]|'([^'\n]*)'|"([^"\n]*)"|[A-Za-z_][A-Za-z0-9_]*/y;
  let at = 0;
  while (at < source.length) {
    pattern.lastIndex = at;
    const match = pattern.exec(source);
    if (!match) throw new Error(`${where}: cannot read the text from ${JSON.stringify(source.slice(at, at + 12))}`);
    const [text, word, caption] = match;
    at = pattern.lastIndex;
    if (/^\s/.test(text)) continue;
    if (word !== undefined) {
      if (word === "") throw new Error(`${where}: an empty word ''`);
      lexemes.push({ kind: "word", text: word });
    } else if (caption !== undefined) {
      const before = lexemes.at(-1);
      if (before?.kind !== "name" || caption === "")
        throw new Error(`${where}: a caption "${caption}" not after a name`);
      lexemes.push({ kind: "caption", text: caption });
    } else if (/^[A-Za-z_]/.test(text)) lexemes.push({ kind: "name", text });
    else lexemes.push({ kind: "mark", text: text as "::=" });
  }
  return lexemes;
}

/** The names of the rules and the kinds of tokens, the words and the captions the rules draw, each once. */
export function syntaxWords(rules: SyntaxRule[]): { names: string[]; words: string[]; captions: string[] } {
  const names = new Set<string>();
  const words = new Set<string>();
  const captions = new Set<string>();
  const visit = (node: SyntaxNode): void => {
    if (node.kind === "word") words.add(node.text);
    else if (node.kind === "token" || node.kind === "rule") {
      names.add(node.name);
      if (node.caption !== undefined) captions.add(node.caption);
    } else if (node.kind === "sequence") node.items.forEach(visit);
    else if (node.kind === "choice") node.options.forEach(visit);
    else visit(node.item);
  };
  for (const rule of rules) {
    names.add(rule.name);
    visit(rule.body);
  }
  return { names: [...names], words: [...words], captions: [...captions] };
}
