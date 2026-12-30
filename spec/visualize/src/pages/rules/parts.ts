const NUMBERED: Record<string, string> = {
  cases: "場合",
  conditions: "条件",
  exceptions: "例外",
  examples: "例",
  reasons: "理由など",
  notes: "注記",
  rows: "行",
  sequence: "順序",
  steps: "計算",
  terms: "項",
  then: "結果",
  result: "結果",
};

const WHOLE: Record<string, string> = {
  on: "場面",
  when: "条件",
  then: "結果",
  statement: "文",
  otherwise: "どれにも当てはまらないとき",
  result: "結果",
  expression: "式",
};

const NAMED = new Set(["rows", "kinds", "attributes", "fields"]);

/** The Japanese name of a position inside an item (e.g. "cases.1"), or undefined for a position it does not know. */
export function partLabel(part: string): string | undefined {
  const dot = part.indexOf(".");
  if (dot < 0) return WHOLE[part];
  const head = part.slice(0, dot);
  const rest = part.slice(dot + 1);
  if (/^\d+$/.test(rest) && NUMBERED[head] !== undefined) return `${NUMBERED[head]} ${rest}`;
  return NAMED.has(head) ? rest : undefined;
}
