import type { ReactNode } from "react";
import { itemHref } from "../../../item/item-href";
import type { RelatedItem, RelatedRule } from "../related";
import { model } from "../types";

export function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="flows-section">
      <h3>{title}</h3>
      {children}
    </section>
  );
}

export function TextList({ title, texts }: { title: string; texts: string[] }) {
  if (texts.length === 0) return null;
  return (
    <Section title={title}>
      <ul>
        {texts.map((text) => (
          <li key={text}>{text}</li>
        ))}
      </ul>
    </Section>
  );
}

const FEW_CASES = 4;

function Cases({ cases, open }: { cases: RelatedRule["cases"]; open: boolean }) {
  return (
    <details className="flows-cases" open={open}>
      <summary>場合分け {cases.length} 件</summary>
      <dl>
        {cases.map(({ when, then }, index) => (
          <div key={`${index}-${when}`}>
            <dt>{when}</dt>
            <dd>{then}</dd>
          </div>
        ))}
      </dl>
    </details>
  );
}

type RuleListProps = { title: string; rules: RelatedRule[]; showsCases?: boolean };

/** `showsCases` opens the cases of the rules that have only a few. */
export function RuleList({ title, rules, showsCases = false }: RuleListProps) {
  if (rules.length === 0) return null;
  return (
    <Section title={title}>
      <ul>
        {rules.map(({ id, text, cases, parts, flows }) => (
          <li key={id}>
            <a href={itemHref(`rules.${id}`)}>{text}</a>
            {parts.length > 0 && <div className="flows-rule-parts">規則のうち: {parts.join("、")}</div>}
            {cases.length > 0 && <Cases cases={cases} open={showsCases && cases.length <= FEW_CASES} />}
            {flows.map((flow) => (
              <a key={flow} className="flows-chip flows-chip-detail" href={itemHref(`flows.${flow}`)}>
                <span className="flows-chip-kind">詳しく</span>
                <span className="flows-chip-name">{model.flows[flow].name}</span>
                <span aria-hidden>→</span>
              </a>
            ))}
          </li>
        ))}
      </ul>
    </Section>
  );
}

type ItemListProps = { title: string; refinesMark: string; items: RelatedItem[] };

/** `refinesMark` is put on the items that a link of the kind refines names, or is from. */
export function ItemList({ title, refinesMark, items }: ItemListProps) {
  if (items.length === 0) return null;
  const byKind = Object.entries(Object.groupBy(items, (item) => item.kind));
  return (
    <Section title={title}>
      <dl className="flows-items">
        {byKind.map(([kind, members = []]) => (
          <div key={kind}>
            <dt>{kind}</dt>
            {members.map(({ label, href: link, parts, refines }) => (
              <dd key={label}>
                {link === undefined ? label : <a href={link}>{label}</a>}
                {parts.length > 0 && <span className="flows-muted"> ({parts.join("、")})</span>}
                {refines && <span className="flows-item-mark">{refinesMark}</span>}
              </dd>
            ))}
          </div>
        ))}
      </dl>
    </Section>
  );
}
