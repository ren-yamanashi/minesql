import { useEffect, useRef } from "react";
import { hrefWith, useRoute } from "../../route/route";
import { useVariant, VariantSwitch, type Variant } from "../../variant/variant";
import { ItemCounts, ItemLinks } from "../overview/item/item-links";
import { btreeItems } from "../overview/item/items";
import { meta } from "./meta";
import { rationaleGroups, type RationaleEntry } from "./rationale-groups";
import "./rationales.css";

type Amount = "counts" | "links";

const groups = rationaleGroups(btreeItems);

const amounts: readonly Variant<Amount>[] = [
  { name: "counts", label: "数だけ (押すと開く)" },
  { name: "links", label: "全部のリンク" },
];

function RationaleRow({ entry, amount, isNamed }: { entry: RationaleEntry; amount: Amount; isNamed: boolean }) {
  const route = useRoute();
  const row = useRef<HTMLLIElement>(null);
  useEffect(() => {
    if (isNamed) row.current?.scrollIntoView({ block: "nearest" });
  }, [isNamed]);
  return (
    <li ref={row} className="rationales-row" data-opened={isNamed || undefined}>
      <div className="rationales-grounds">
        {entry.grounds.length === 0 && <span className="rationales-none">モデルに理由の記載がない</span>}
        {entry.grounds.map((ground) => (
          <p key={ground.text}>
            <span className="rationales-tag">{ground.name}</span>
            <span>{ground.text}</span>
          </p>
        ))}
      </div>
      <span className="rationales-arrow" aria-hidden="true">
        {entry.grounds.length > 0 && "→"}
      </span>
      <div className="rationales-claim">
        {entry.on !== undefined && <span className="rationales-on">{entry.on}では、</span>}
        {entry.claim}
      </div>
      <div className="rationales-target">
        <a href={entry.element.href}>{entry.element.label}</a>
        {amount === "counts" && (
          <a
            className="rationales-toggle"
            href={hrefWith(route, { rationale: isNamed ? undefined : entry.id })}
            aria-expanded={isNamed}
          >
            <ItemCounts refs={entry.refs} />
          </a>
        )}
      </div>
      <span className="rationales-lines">{entry.lines} 行目</span>
      {(amount === "links" || isNamed) && (
        <div className="rationales-links">
          <ItemLinks refs={entry.refs} />
        </div>
      )}
    </li>
  );
}

export default function RationalesPage() {
  const amount = useVariant(amounts);
  const named = useRoute().params.get("rationale");
  return (
    <div className="rationales">
      <header>
        <h1>{meta.question}</h1>
        <p>矢印は、左の理由・目的から、右の形や動きになることを表す</p>
      </header>
      <VariantSwitch title="関係する項目の見せ方" variants={amounts} />
      {groups.map((group) => (
        <section key={group.section}>
          <h2>{group.section}</h2>
          <div className="rationales-columns" aria-hidden="true">
            <span>なぜ (理由・目的)</span>
            <span />
            <span>だから、どうなっているか</span>
            <span>どの構成要素か / 関係する項目</span>
            <span>仕様書</span>
          </div>
          <ul>
            {group.rationales.map((entry) => (
              <RationaleRow key={entry.id} entry={entry} amount={amount} isNamed={entry.id === named} />
            ))}
          </ul>
        </section>
      ))}
    </div>
  );
}
