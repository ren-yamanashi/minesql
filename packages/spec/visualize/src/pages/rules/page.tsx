import { useEffect } from "react";
import { itemHref } from "../../item/item-href";
import { href, hrefWith, useRoute } from "../../route/route";
import { useVariant, VariantSwitch, type Variant } from "../../variant/variant";
import { Annotations } from "./annotations";
import { Figure } from "./figure";
import { Filters, Range } from "./filters";
import { formInfo } from "./forms";
import { meta } from "./meta";
import { elementName, type Rule } from "./model";
import { Overview } from "./overview";
import { RuleItem, type ItemContext, type View } from "./rule-item";
import { countOf, groupsOf, scopeOf, type Group, type Grouping } from "./scope";
import "./rules.css";
import "./filters.css";
import "./figures.css";
import "./tables.css";
import "./annotations.css";
import "./overview.css";

const views: readonly Variant<View>[] = [
  { name: "list", label: "1 行ずつ並べ、その場で開く" },
  { name: "split", label: "1 行ずつ並べ、右に開く" },
  { name: "cards", label: "図を初めから並べる" },
];
const groupings: readonly Variant<Grouping>[] = [
  { name: "facet", label: "規則の形 (形で絞ったら構成要素)" },
  { name: "target", label: "何を詳しくした規則か" },
];

function useScrollTo(rule: Rule | undefined, view: View) {
  const id = rule?.id;
  useEffect(() => {
    if (id === undefined) return;
    const target = document.querySelector(`[data-rule="${id}"]`);
    if (target === null) return;
    const { top, bottom } = target.getBoundingClientRect();
    if (top < 60 || bottom > window.innerHeight)
      target.scrollIntoView({ block: view === "split" ? "center" : "start" });
  }, [id, view]);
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

function Detail({ rule }: { rule: Rule | undefined }) {
  if (rule === undefined)
    return <aside className="rules-detail rules-muted">左の規則を選ぶと、ここに図と説明を出す</aside>;
  const { name, question } = formInfo(rule.shape);
  return (
    <aside className="rules-detail">
      <header className="rules-card-header">
        <span>{name}</span>
        <span className="rules-muted">{question}</span>
      </header>
      <Figure rule={rule} />
      <Annotations rule={rule} />
    </aside>
  );
}

export default function RulesPage() {
  const route = useRoute();
  const view = useVariant(views, "view");
  const grouping = useVariant(groupings, "group");
  const scope = scopeOf(route.params);
  useScrollTo(scope.rule, view);

  const around = scope.element === undefined ? undefined : itemHref(`elements.${scope.element}`);
  const isOverview = ["element", "form", "rule", "all"].every((name) => !route.params.has(name));
  const context: ItemContext = {
    view,
    element: scope.element,
    hrefOf: (rule) => hrefWith(route, { element: scope.element, form: scope.form, rule }),
  };
  return (
    <div className={`rules-page rules-view-${view}`}>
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
          <div className="rules-variants">
            <VariantSwitch title="開き方" variants={views} param="view" />
            <VariantSwitch title="まとめ方" variants={groupings} param="group" />
          </div>
          <div className="rules-body">
            <div>
              {groupsOf(scope, grouping).map((group) => (
                <GroupList
                  key={group.key}
                  group={group}
                  trail={scope.trail}
                  context={{ ...context, element: scope.element ?? (scope.form === undefined ? undefined : group.key) }}
                />
              ))}
            </div>
            {view === "split" && <Detail rule={scope.rule} />}
          </div>
        </>
      )}
    </div>
  );
}
