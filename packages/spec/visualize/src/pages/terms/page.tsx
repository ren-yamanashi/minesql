import { useEffect, useRef } from "react";
import { hrefWith, useRoute } from "../../route/route";
import { ItemCounts, ItemLinks } from "../overview/item/item-links";
import { btreeItems } from "../overview/item/items";
import { meta } from "./meta";
import { termGroups, type TermEntry } from "./term-groups";
import "./terms.css";

const groups = termGroups(btreeItems);

function TermRow({ term, isOpened }: { term: TermEntry; isOpened: boolean }) {
  const route = useRoute();
  const row = useRef<HTMLLIElement>(null);
  useEffect(() => {
    if (isOpened) row.current?.scrollIntoView({ block: "nearest" });
  }, [isOpened]);
  return (
    <li ref={row} className="terms-row" data-opened={isOpened || undefined}>
      <a
        className="terms-head"
        href={hrefWith(route, { term: isOpened ? undefined : term.id })}
        aria-expanded={isOpened}
      >
        <span className="terms-name">{term.name}</span>
        <span>{term.definition}</span>
        <ItemCounts refs={term.usedBy} />
      </a>
      {isOpened && (
        <div className="terms-detail">
          <h3>「{term.name}」を使う項目</h3>
          <ItemLinks refs={term.usedBy} />
          {term.uses.length > 0 && (
            <>
              <h3>定義に出てくる項目</h3>
              <ItemLinks refs={term.uses} />
            </>
          )}
          <p>仕様書の{term.source}</p>
        </div>
      )}
    </li>
  );
}

export default function TermsPage() {
  const opened = useRoute().params.get("term");
  return (
    <div className="terms">
      <header>
        <h1>{meta.question}</h1>
        <p>語を、それが属する構成要素ごとに並べる。行を押すと、その語を使う項目へのリンクが開く</p>
      </header>
      <div className="terms-columns" aria-hidden="true">
        <span>属する構成要素</span>
        <span>語</span>
        <span>定義</span>
        <span>この語を使う項目の数</span>
      </div>
      {groups.map((group) => (
        <section key={group.element.id} className="terms-group">
          <h2>
            <a href={group.element.href}>{group.element.label}</a>
          </h2>
          <ul>
            {group.terms.map((term) => (
              <TermRow key={term.id} term={term} isOpened={term.id === opened} />
            ))}
          </ul>
        </section>
      ))}
    </div>
  );
}
