import { useEffect } from "react";
import { itemHref } from "../../item/item-href";
import { href, hrefWith, useRoute } from "../../route/route";
import { Filters, Range } from "./filters";
import { meta } from "./meta";
import { elementName, type Rule } from "./model";
import { Overview } from "./overview";
import { RuleItem, type ItemContext } from "./rule-item";
import { countOf, groupsOf, scopeOf, type Group } from "./scope";
import "./rules.css";
import "./filters.css";
import "./figures.css";
import "./tables.css";
import "./annotations.css";
import "./overview.css";

function useScrollTo(rule: Rule | undefined) {
  const id = rule?.id;
  useEffect(() => {
    if (id === undefined) return;
    const target = document.querySelector(`[data-rule="${id}"]`);
    if (target === null) return;
    const { top, bottom } = target.getBoundingClientRect();
    if (top < 60 || bottom > window.innerHeight) target.scrollIntoView({ block: "start" });
  }, [id]);
}

function GroupList({ group, trail, context }: { group: Group; trail: string[]; context: ItemContext }) {
  return (
    <section className="rules-group">
      <h2>
        {group.title}
        {group.question !== undefined && <span className="rules-group-question">{group.question}</span>}
        <span className="rules-chip-count">{group.rules.length} 件</span>
      </h2>
      {group.rules.map((rule) => (
        <RuleItem key={rule.id} rule={rule} trail={trail} context={context} />
      ))}
    </section>
  );
}

export default function RulesPage() {
  const route = useRoute();
  const scope = scopeOf(route.params);
  useScrollTo(scope.rule);

  const around = scope.element === undefined ? undefined : itemHref(`elements.${scope.element}`);
  const isOverview = ["element", "form", "rule", "all"].every((name) => !route.params.has(name));
  const context: ItemContext = {
    element: scope.element,
    hrefOf: (rule) => hrefWith(route, { element: scope.element, form: scope.form, rule }),
  };
  return (
    <div className="rules-page">
      <h1>{meta.question}</h1>
      {isOverview ? (
        <Overview />
      ) : (
        <>
          <a href={href("rules")}>← 件数の表へ戻る</a>
          <Filters
            scope={scope}
            hrefOf={(changes) =>
              hrefWith(route, {
                ...changes,
                rule: undefined,
                all: changes.element === undefined && changes.form === undefined ? "1" : undefined,
              })
            }
          />
          {scope.element !== undefined && countOf(scope.element) === 0 ? (
            <p className="rules-scope">
              <strong>「{elementName(scope.element)}」の規則は無い。</strong>{" "}
              {around !== undefined && <a href={around}>これを持つ構成要素の規則を見る</a>}
            </p>
          ) : (
            <Range scope={scope} />
          )}
          {groupsOf(scope).map((group) => (
            <GroupList
              key={group.key}
              group={group}
              trail={scope.trail}
              context={{ ...context, element: scope.element ?? (scope.form === undefined ? undefined : group.key) }}
            />
          ))}
        </>
      )}
    </div>
  );
}
