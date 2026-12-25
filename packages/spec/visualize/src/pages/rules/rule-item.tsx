import { Annotations } from "./annotations";
import { Figure } from "./figure";
import { formInfo } from "./forms";
import { headlineOf } from "./headline";
import { childrenOf } from "./hierarchy";
import { elementName, type Rule } from "./model";

export type View = "list" | "split" | "cards";

export type ItemContext = {
  view: View;
  /** The element that needs no name on each rule, because the page or the group already names it. */
  element?: string;
  /** The hash that opens the given rule, or closes the open one. */
  hrefOf: (rule: string | undefined) => string;
};

type Props = { rule: Rule; trail: string[]; context: ItemContext };

function Mark({ rule }: { rule: Rule }) {
  const { mark, name } = formInfo(rule.shape);
  return (
    <span className="rules-mark" title={name}>
      {mark}
    </span>
  );
}

function Row({ rule, isCurrent, href, element }: { rule: Rule; isCurrent: boolean; href: string; element?: string }) {
  const { condition, text, note } = headlineOf(rule);
  const details = childrenOf(rule).length;
  return (
    <a className="rules-row" href={href} aria-current={isCurrent ? "true" : undefined}>
      <Mark rule={rule} />
      <span className="rules-row-text">
        {condition !== undefined && (
          <>
            <span className="rules-row-condition">{condition}</span>
            <span className="rules-arrow" role="img" aria-label="ならば" />
          </>
        )}
        {text}
        {note !== undefined && <span className="rules-row-note">{note}</span>}
      </span>
      {rule.of !== element && <span className="rules-row-element">{elementName(rule.of)}</span>}
      {details > 0 && <span className="rules-row-details">詳しい規則 {details}</span>}
    </a>
  );
}

export function Children({ rule, trail, context }: Props) {
  const children = childrenOf(rule);
  if (children.length === 0) return null;
  return (
    <section className="rules-children">
      <h4>詳しい規則 {children.length} 件 (この規則の場合の 1 つ、例外、細目)</h4>
      {children.map((child) => (
        <RuleItem key={child.id} rule={child} trail={trail} context={context} />
      ))}
    </section>
  );
}

/** `trail` holds the rules to open below the parent of this rule: this rule is open when it comes first. */
export function RuleItem({ rule, trail, context }: Props) {
  const isOpen = trail[0] === rule.id;
  const isCurrent = isOpen && trail.length === 1;
  const rest = isOpen ? trail.slice(1) : [];
  const { view, element, hrefOf } = context;

  if (view === "split" || (view === "list" && !isOpen)) {
    return (
      <div data-rule={isCurrent ? rule.id : undefined}>
        <Row rule={rule} isCurrent={isCurrent} href={hrefOf(rule.id)} element={element} />
        {isOpen && <Children rule={rule} trail={rest} context={context} />}
      </div>
    );
  }

  const { name, question } = formInfo(rule.shape);
  const details = childrenOf(rule).length;
  return (
    <article className="rules-card" data-rule={isCurrent ? rule.id : undefined} data-current={isCurrent}>
      <header className="rules-card-header">
        <Mark rule={rule} />
        <span>{name}</span>
        {isCurrent && <span className="rules-muted">{question}</span>}
        {rule.of !== element && <span className="rules-row-element">{elementName(rule.of)}</span>}
        <a className="rules-button" href={hrefOf(isCurrent ? undefined : rule.id)}>
          {isCurrent ? "閉じる" : `説明${details > 0 ? `と詳しい規則 ${details} 件` : ""}を開く`}
        </a>
      </header>
      <Figure rule={rule} />
      {isOpen && <Children rule={rule} trail={rest} context={context} />}
      {isCurrent && <Annotations rule={rule} />}
    </article>
  );
}
