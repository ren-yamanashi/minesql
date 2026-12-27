import { type ReactNode, useState } from "react";
import { href, hrefWith, useRoute } from "../../route/route";
import { titleOf } from "../rules/headline";
import { findRules, type Found } from "./find";

function Results({ found }: { found: Found[] }) {
  if (found.length === 0) return <p className="questions-hint">当てはまる規則は無い</p>;
  return (
    <>
      <p className="questions-hint">当てはまる規則 {found.length} 件</p>
      <ul className="questions-found">
        {found.map(({ rule, questions }) => (
          <li key={rule.id}>
            <a href={href("rules", { rule: rule.id })}>{titleOf(rule)}</a>
            {questions.map(({ id, text }) => (
              <a key={id} className="questions-tag" href={href("questions", { q: id })}>
                {text}
              </a>
            ))}
          </li>
        ))}
      </ul>
    </>
  );
}

/** The field to find a rule by a word, with `children` below it while the field is empty. */
export function Finder({ children }: { children: ReactNode }) {
  const route = useRoute();
  const [query, setQuery] = useState(route.params.get("find") ?? "");
  const change = (next: string) => {
    setQuery(next);
    // Kept in the URL without a new entry for each letter, so that the way back from a rule shows the results again
    window.history.replaceState(null, "", hrefWith(route, { find: next === "" ? undefined : next }));
  };
  return (
    <>
      <input
        className="questions-find"
        type="search"
        value={query}
        onChange={(event) => change(event.target.value)}
        placeholder="語や数で規則を探す (例: 8126、照合順序)"
        aria-label="語や数で規則を探す"
      />
      {query.trim() === "" ? children : <Results found={findRules(query)} />}
    </>
  );
}
