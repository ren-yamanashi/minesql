import type { PageProse } from "../../site/prose.ts";
import { MarkdownNode, phrasing } from "../relation/spec-markdown.tsx";
import { Heading, Section } from "../ui/section.tsx";

/** A section of the specification as written, under its heading; its `####` subsections under headings a level below. */
export function Prose({ prose }: { prose: PageProse }) {
  return (
    <Section className="flow prose-section" heading={prose.title} headingClassName="flow-title">
      <div className="prose-text">
        {prose.nodes.map((node, index) =>
          node.type === "heading" ? (
            <Heading key={index} className="prose-subheading">
              {phrasing(node.children)}
            </Heading>
          ) : (
            <MarkdownNode key={index} node={node} />
          ),
        )}
      </div>
    </Section>
  );
}
