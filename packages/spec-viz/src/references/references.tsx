import texts from "virtual:ui-texts";
import type { PageReferences } from "../../site/references.ts";
import { MarkdownNode } from "../relation/spec-markdown.tsx";
import { Section } from "../ui/section.tsx";

/**
 * The lists of references of the page's documents at the end of the page, as the specification writes them: each link
 * with the lines under it. Each list is under its document's title when the page shows more than one.
 */
export function References({ lists }: { lists: PageReferences[] }) {
  return (
    <Section className="references" heading={texts.references.heading} headingClassName="section-heading">
      {lists.map((list) => {
        const nodes = list.nodes.map((node, index) => <MarkdownNode key={index} node={node} />);
        return lists.length > 1 ? (
          <Section key={list.id} heading={list.document} headingClassName="references-document">
            {nodes}
          </Section>
        ) : (
          <div key={list.id}>{nodes}</div>
        );
      })}
    </Section>
  );
}
