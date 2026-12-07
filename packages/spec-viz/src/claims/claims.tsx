import { useState } from "react";
import texts from "virtual:ui-texts";
import { filterClaims } from "../../site/claim-search.ts";
import type { PageClaimGroup, PageClaims } from "../../site/claims.ts";
import { fill } from "../../site/ui-texts.ts";
import { MarkdownNode, phrasing } from "../relation/spec-markdown.tsx";
import { PageLink } from "../ui/frame.tsx";
import { SearchField } from "../ui/search-field.tsx";
import { Section } from "../ui/section.tsx";
import { ClaimEntryView } from "./claim-entry.tsx";

interface ClaimsProps {
  lists: PageClaims[];
  /** The path of the page shown, which a group does not link to. */
  path: string;
  navigate: (path: string) => void;
}

/** The claims of the logical model of the page's documents with their sources, each list with its filter. */
export function Claims({ lists, path, navigate }: ClaimsProps) {
  return lists.map((list) => <ClaimList key={list.id} list={list} path={path} navigate={navigate} />);
}

function ClaimList({ list, path, navigate }: { list: PageClaims; path: string; navigate: (path: string) => void }) {
  const [query, setQuery] = useState("");
  const filtered = filterClaims(list.groups, query);
  const words = query.trim();
  const status =
    words === ""
      ? fill(texts.claims.all, { count: String(filtered.total) })
      : fill(texts.claims.found, { shown: String(filtered.count), count: String(filtered.total), words });
  return (
    <Section className="claims" heading={list.title} headingClassName="section-heading">
      {list.intro.map((node, index) => (
        <MarkdownNode key={index} node={node} />
      ))}
      <p className="claims-hint">{texts.claims.hint}</p>
      <SearchField
        label={texts.claims.filter}
        value={query}
        onChange={setQuery}
        clear={texts.claims.clear}
        status={status}
      />
      {filtered.count === 0 && <p className="claims-none">{texts.claims.none}</p>}
      {list.groups.map((group, index) => {
        const shown = filtered.shown[index] ?? [];
        return shown.length === 0 ? null : (
          <ClaimGroup key={group.id} group={group} shown={shown} path={path} navigate={navigate} />
        );
      })}
    </Section>
  );
}

interface ClaimGroupProps {
  group: PageClaimGroup;
  /** The indexes of the claims the filter shows. */
  shown: number[];
  path: string;
  navigate: (path: string) => void;
}

/** The claims of one subsection under its heading, with a link to the page of the document the heading names. */
function ClaimGroup({ group, shown, path, navigate }: ClaimGroupProps) {
  const { page } = group;
  return (
    <Section className="claim-group" heading={phrasing(group.heading)} headingClassName="claim-group-heading">
      {page && page.path !== path && (
        <p className="child-link">
          <PageLink path={page.path} navigate={navigate}>
            {fill(texts.chrome.child, { title: page.title })}
          </PageLink>
        </p>
      )}
      <ul className="claim-list">
        {shown.map((index) => {
          const claim = group.claims[index];
          return claim ? (
            <li className="claim" key={index}>
              <ClaimEntryView entry={claim} />
            </li>
          ) : null;
        })}
      </ul>
    </Section>
  );
}
