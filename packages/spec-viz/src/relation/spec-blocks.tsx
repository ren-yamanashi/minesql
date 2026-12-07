import { useContext } from "react";
import type { SpecBlock } from "../../site/relation-blocks.ts";
import type { ShownSection } from "../../site/relation-content.ts";
import { Band } from "../layout/byte-layouts.tsx";
import { RangeMap } from "../range/range-map.tsx";
import { SequencePlayer } from "../sequence/sequence-player.tsx";
import { ClassDiagram } from "./class-diagram.tsx";
import { LinksContext, MarkdownNode, phrasing } from "./spec-markdown.tsx";

type Letters = ShownSection["letters"];

interface SpecBlocksProps {
  blocks: SpecBlock[];
  /** The heading level of the section the blocks are in: a subsection's heading is drawn below it. */
  level: number;
  /** The sections the messages of the blocks' sequence diagrams open. */
  letters?: Letters | undefined;
}

/** The blocks of a section of the specification, in the order the specification writes them. */
export function SpecBlocks({ blocks, level, letters = [] }: SpecBlocksProps) {
  return (
    <div className="spec-blocks">
      {blocks.map((block, index) => (
        <Block key={index} block={block} level={level} letters={letters} />
      ))}
    </div>
  );
}

function Block({ block, level, letters }: { block: SpecBlock; level: number; letters: Letters }) {
  switch (block.kind) {
    case "markdown":
      return <MarkdownNode node={block.node} />;
    case "heading": {
      const Heading = `h${Math.min(level + block.depth, 6)}` as "h4";
      return (
        <Heading id={block.anchor} className="spec-heading">
          {phrasing(block.children)}
        </Heading>
      );
    }
    case "sequence":
      return (
        <SequencePlayer
          sequence={block.sequence}
          tables={[]}
          letter={(id, open) => <Letter id={id} open={open} letters={letters} level={level} />}
        />
      );
    case "diagram":
      return <ClassDiagram diagram={{ id: block.source, title: "", source: block.source }} />;
    case "band":
      return <Band table={block.table} onOpen={() => undefined} bandRef={() => undefined} />;
    case "ranges":
      return <RangeMap ranges={block.ranges} />;
  }
}

/** The section a message opens: its heading and its blocks, its links to the other messages' sections opening them. */
function Letter({
  id,
  open,
  letters,
  level,
}: {
  id: string;
  open: (id: string) => void;
  letters: Letters;
  level: number;
}) {
  const links = useContext(LinksContext);
  const letter = letters.find((candidate) => candidate.id === id);
  if (!letter) return null;
  const Heading = `h${Math.min(level + 1, 6)}` as "h4";
  return (
    <LinksContext value={{ ...links, open, letters: letters.map((candidate) => candidate.id) }}>
      <div className="spec-letter">
        <Heading className="spec-heading">{letter.heading}</Heading>
        <SpecBlocks blocks={letter.blocks} level={level + 1} />
      </div>
    </LinksContext>
  );
}
