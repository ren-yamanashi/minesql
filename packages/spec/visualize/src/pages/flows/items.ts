import { itemHref } from "../../item/item-href";
import { relationText } from "../../item/relation-text";
import {
  listOf,
  splitTarget,
  stepOfPart,
  stepText,
  type Link,
  type Model,
  type Quantity,
  type Reason,
  type Rule,
} from "./types";

const joined = (value: string | string[] | undefined): string => listOf(value).join("。");

const conditionsOf = (rule: Rule, answers: string[]): string =>
  answers
    .flatMap((answer, index) => {
      if (answer === "any") return [];
      const condition = rule.conditions?.[index] ?? "";
      return [answer === "yes" ? condition : `「${condition}」ではない`];
    })
    .join("、かつ ");

export type Case = { when: string; then: string };

/** The cases of a rule in the order the model writes them. Empty for a rule that has no cases. */
export function casesOf(rule: Rule): Case[] {
  const cases = (rule.cases ?? []).map((item) => ({ when: item.when, then: joined(item.then) }));
  const rows = (rule.rows ?? []).map((row) => {
    if (row.key !== undefined) {
      const values = (row.value ?? []).map((value, index) =>
        rule.values !== undefined && rule.values.length > 1 ? `${rule.values[index]}: ${value}` : value,
      );
      return { when: row.key.join("、"), then: values.join(" / ") };
    }
    return { when: conditionsOf(rule, row.when ?? []) || "上のどれにも当たらない", then: joined(row.then) };
  });
  const otherwise = rule.otherwise === undefined ? [] : [{ when: "どれにも当たらない", then: joined(rule.otherwise) }];
  return [...cases, ...rows, ...otherwise];
}

/** What a rule says in one sentence or formula. */
export function ruleText(rule: Rule): string {
  if (rule.statement !== undefined) return rule.statement;
  if (rule.expression !== undefined) return `${rule.name} = ${rule.expression}`;
  if (rule.shape === "reaction") return [rule.on, rule.when, joined(rule.then)].filter(Boolean).join(" → ");
  const subject = rule.name ?? rule.on ?? "";
  const results = new Set(casesOf(rule).map((item) => item.then));
  return results.size === 1 ? `${subject} → ${[...results][0]}` : subject;
}

/** The case of a rule that a part names, such as "cases.1", "rows.GE" or "otherwise". */
export function caseOfPart(rule: Rule, part: string | undefined): Case | undefined {
  if (part === undefined) return undefined;
  const cases = casesOf(rule);
  if (part === "otherwise") return cases.at(-1);
  const { kind, key } = splitTarget(part);
  if (kind !== "cases" && kind !== "rows") return undefined;
  return cases[Number(key) - 1] ?? cases.find((item) => item.when === key);
}

const rulePartNames = { on: "場面", when: "条件", then: "結果" };

/** A part of a rule that is not a case, in words, such as "then.2" as the second result. */
export function partOfRule(rule: Rule, part: string | undefined): string | undefined {
  if (part === undefined) return undefined;
  const [key, position] = part.split(".");
  if (key !== "on" && key !== "when" && key !== "then") return undefined;
  const texts = listOf(rule[key]);
  if (position === undefined) return texts.length === 0 ? undefined : `${rulePartNames[key]}「${texts.join("。")}」`;
  const text = texts[Number(position) - 1];
  return text === undefined ? undefined : `${rulePartNames[key]} ${position}「${text}」`;
}

export type Item = { kind: string; label: string; href?: string; part?: string };

const partLabel = (part: string | undefined): string | undefined => {
  if (part === undefined) return undefined;
  const { kind, key } = splitTarget(part);
  return ["kinds", "attributes", "fields"].includes(kind) ? key : undefined;
};

/** The kind, the label and the page of the item a link names. */
export function itemOf(model: Model, { to, part }: Pick<Link, "to" | "part">): Item {
  return { ...namedOf(model, to, part), href: itemHref(to, part) };
}

function namedOf(model: Model, to: string, part: string | undefined): Omit<Item, "href"> {
  const { kind, key } = splitTarget(to);
  const detail = partLabel(part);
  switch (kind) {
    case "elements":
      return { kind: "構成要素", label: model.elements[key].name, part: detail };
    case "terms":
      return { kind: "語", label: model.terms[key].name };
    case "layouts":
      return { kind: "配置", label: model.layouts[key].name, part: detail };
    case "rules":
      return { kind: "規則", label: ruleText(model.rules[key]) };
    case "flows": {
      const flow = model.flows[key];
      const step = stepOfPart(part);
      return { kind: "流れ", label: step === undefined ? flow.name : `${flow.name}: ${stepText(flow.steps[step])}` };
    }
    case "relations":
      return { kind: "関係", label: relationText(key) };
    case "responsibilities": {
      const item = model.responsibilities[key];
      return { kind: "担うこと", label: item.name ?? item.text };
    }
    case "rationales":
      return { kind: "理由", label: model.rationales[key].claim };
    default:
      return { kind, label: key };
  }
}

const signs: Record<string, string> = { "!=": "≠", ">=": "≥", "<=": "≤", "-": "−", "*": "×", "/": "÷", "~": "→" };
const roundings = { floor: "切り捨て", ceil: "切り上げ", round: "四捨五入" };

export function quantityText({ subject, op, value, unit, rounding, given }: Quantity): string {
  const text = `${subject} ${signs[op] ?? op} ${value}${unit === undefined ? "" : ` ${unit}`}`;
  const notes = [given, rounding && roundings[rounding]].filter(Boolean).join("、");
  return notes === "" ? text : `${text} (${notes})`;
}

const reasonKinds = { because: "理由", purpose: "目的", use: "用途", consequence: "帰結" };

export const reasonText = ({ kind, when, text }: Reason): string =>
  `${reasonKinds[kind]}: ${when === undefined ? "" : `${when}のとき、`}${text}`;

/**
 * The texts of the list `list` of an item, each followed by the reasons that name it by its position, like "steps.5".
 * A reason that names the whole list follows the last text.
 */
export function withReasons(texts: string[], reasons: Reason[], list: string): string[] {
  return texts.map((text, index) => {
    const isLast = index === texts.length - 1;
    const named = reasons.filter(({ part }) => part === `${list}.${index + 1}` || (isLast && part === list));
    return [text, ...named.map((reason) => `(${reasonText(reason)})`)].join(" ");
  });
}
