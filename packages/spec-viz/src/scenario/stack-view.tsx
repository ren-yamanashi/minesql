import type { CSSProperties } from "react";
import texts from "virtual:ui-texts";
import type { StackBlock, StackWords } from "../../extract/scenario-stack.ts";
import { fill } from "../../site/ui-texts.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { Decor } from "../ui/decor.tsx";
import { NamedList } from "../ui/list.tsx";
import { stackChanges } from "./stack-changes.ts";

const words = texts.scenarios;

/**
 * What the ends of the stack are, beside it: its top above an arrow that points up from its bottom. Screen readers read
 * the name of the stack instead.
 */
export function StackAxis({ stack }: { stack: StackWords }) {
  return (
    <Decor className="stack-axis">
      <span>{stack.top}</span>
      <span className="stack-axis-line" />
      <span>{stack.bottom}</span>
    </Decor>
  );
}

interface StackViewProps {
  stack: StackWords;
  /** The stack before the step; undefined before the first step, which changes nothing. */
  before: StackBlock[] | undefined;
  after: StackBlock[];
  /** How many blocks the stack has room for (see stackRoom). */
  room: number;
}

/**
 * The stack after a step, its top first: each block with its label and its status, the marked status in the module's
 * color with a mark, the blocks the step pushed with the word of a push, the blocks whose status it changed with an
 * arrow, and the blocks it popped above the stack, dashed, with the word of a pop.
 */
export function StackView({ stack, before, after, room }: StackViewProps) {
  const changes = before ? stackChanges(before, after) : { popped: [], pushed: [], changed: [] };
  const blocks = after.map((block, index) => ({ block, index })).reverse();
  return (
    <div className="stack" style={{ "--stack-room": room } as CSSProperties}>
      {changes.popped.map((block, index) => (
        <p className="stack-block stack-popped" key={`popped ${index}`}>
          <span className="stack-tag">{stack.popped}</span>
          <Block block={block} stack={stack} changed={false} />
        </p>
      ))}
      {after.length === 0 && changes.popped.length === 0 && <p className="stack-empty">{stack.empty}</p>}
      <NamedList className="stack-blocks" name={fill(words.stack, { top: stack.top, bottom: stack.bottom })}>
        {blocks.map(({ block, index }) => (
          <li
            className={block.status === stack.marked ? "stack-block stack-marked" : "stack-block"}
            key={`${index} ${block.label ?? ""} ${block.status}`}
          >
            {changes.pushed.includes(index) && <span className="stack-tag">{stack.pushed}</span>}
            <Block block={block} stack={stack} changed={changes.changed.includes(index)} />
          </li>
        ))}
      </NamedList>
    </div>
  );
}

function Block({ block, stack, changed }: { block: StackBlock; stack: StackWords; changed: boolean }) {
  return (
    <>
      {block.label && (
        <span className="stack-label">
          <InlineText text={block.label} />
        </span>
      )}
      <span className={changed ? "stack-status stack-changed" : "stack-status"}>
        {changed && <Decor className="stack-mark">→</Decor>}
        {block.status === stack.marked && <Decor className="stack-mark">✕</Decor>}
        {block.status}
      </span>
    </>
  );
}
