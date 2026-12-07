import type { PhrasingContent, RootContent, TableCell } from "mdast";
import { createContext, Fragment, type ReactNode, useContext } from "react";
import { Button } from "../ui/button.tsx";
import { scrollBehavior } from "../ui/motion.ts";
import { textPieces } from "../ui/text-pieces.ts";

/** Where a link to a section of the specification goes: a message's contents of the stage, or an element of the page. */
export interface SectionLinks {
  /** The sections of the stage's messages, opened in place of the one shown. */
  open?: ((id: string) => void) | undefined;
  letters: string[];
  /** The page's element of each section shown in the page's flow, keyed by the section's id. */
  anchors: Record<string, string>;
}

export const LinksContext = createContext<SectionLinks>({ letters: [], anchors: {} });

/** A node of the specification's Markdown, drawn as the specification writes it. */
export function MarkdownNode({ node }: { node: RootContent }): ReactNode {
  switch (node.type) {
    case "paragraph":
      return <p>{phrasing(node.children)}</p>;
    case "list": {
      const items = node.children.map((item, index) => (
        <li key={index}>
          {item.children.map((child, at) => (
            <MarkdownNode key={at} node={child} />
          ))}
        </li>
      ));
      return node.ordered ? <ol start={node.start ?? 1}>{items}</ol> : <ul>{items}</ul>;
    }
    case "table": {
      const [head, ...body] = node.children;
      const align = (index: number) => node.align?.[index] ?? undefined;
      const cells = (row: TableCell[], Cell: "th" | "td") =>
        row.map((cell, index) => (
          <Cell key={index} style={{ textAlign: align(index) ?? "left" }}>
            {phrasing(cell.children)}
          </Cell>
        ));
      return (
        <div className="spec-table">
          <table>
            {head && (
              <thead>
                <tr>{cells(head.children, "th")}</tr>
              </thead>
            )}
            <tbody>
              {body.map((row, index) => (
                <tr key={index}>{cells(row.children, "td")}</tr>
              ))}
            </tbody>
          </table>
        </div>
      );
    }
    case "code":
      return (
        <pre className="spec-code">
          <code>{node.value}</code>
        </pre>
      );
    case "blockquote":
      return (
        <blockquote>
          {node.children.map((child, index) => (
            <MarkdownNode key={index} node={child} />
          ))}
        </blockquote>
      );
    case "thematicBreak":
      return <hr />;
    default:
      return null;
  }
}

/** Inline Markdown: text, code spans, emphasis, line breaks and links. */
export function phrasing(nodes: PhrasingContent[]): ReactNode[] {
  return nodes.map((node, index) => <Inline key={index} node={node} />);
}

function Inline({ node }: { node: PhrasingContent }): ReactNode {
  switch (node.type) {
    case "text":
      return pieces(node.value);
    case "inlineCode":
      return <code>{pieces(node.value)}</code>;
    case "strong":
      return <strong>{phrasing(node.children)}</strong>;
    case "emphasis":
      return <em>{phrasing(node.children)}</em>;
    case "delete":
      return <del>{phrasing(node.children)}</del>;
    case "break":
      return <br />;
    case "html":
      return /^<br\s*\/?>$/i.test(node.value) ? <br /> : node.value;
    case "link":
      return <Link url={node.url}>{phrasing(node.children)}</Link>;
    default:
      return "children" in node ? phrasing(node.children as PhrasingContent[]) : null;
  }
}

/** A link of the specification: to the web, to a section the page shows, or its text alone when it goes nowhere. */
function Link({ url, children }: { url: string; children: ReactNode }) {
  const { open, letters, anchors } = useContext(LinksContext);
  if (/^https?:\/\//.test(url)) {
    return (
      <a href={url} target="_blank" rel="noreferrer">
        {children}
      </a>
    );
  }
  const id = url.startsWith("section:") ? url.slice("section:".length) : undefined;
  if (id !== undefined && open && letters.includes(id)) {
    return (
      <Button kind="plain" className="spec-link" onClick={() => open(id)}>
        {children}
      </Button>
    );
  }
  const anchor = id === undefined ? undefined : anchors[id];
  if (anchor === undefined) return children;
  return (
    <a
      href={`#${anchor}`}
      onClick={(event) => {
        event.preventDefault();
        document.getElementById(anchor)?.scrollIntoView({ behavior: scrollBehavior(), block: "start" });
      }}
    >
      {children}
    </a>
  );
}

/** Inline Markdown of the texts (code spans in backticks, line breaks as `\n`) as the page draws it. */
export function InlineText({ text }: { text: string }) {
  return text
    .split(/(`[^`]+`)/)
    .map((part, index) =>
      /^`[^`]+`$/.test(part) ? <code key={index}>{pieces(part.slice(1, -1))}</code> : pieces(part),
    );
}

/** The text with its line breaks, and the places a word may break (see textPieces). */
function pieces(text: string): ReactNode[] {
  return textPieces(text).map((piece, index) => {
    if (piece.kind === "words") return <Fragment key={index}>{piece.text}</Fragment>;
    return piece.kind === "line" ? <br key={index} /> : <wbr key={index} />;
  });
}
