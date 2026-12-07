import texts from "virtual:ui-texts";
import type { PageTree, PageTreeNode } from "../../site/trees.ts";
import { inlineHtml } from "../layout/field-html.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { Figure } from "../ui/figure.tsx";
import { hintTrigger } from "../ui/hint.ts";
import { Section } from "../ui/section.tsx";
import { useTreeForm } from "./tree-form.ts";

const words = texts.trees;

/**
 * The nodes of a tree from the top down, each with its tags and with the label of the line from its parent; a faded
 * node pale, its line dashed. The children of a node are spread side by side under it when the tree fits the width,
 * and else run down indented under it. A node with a description shows it on hover and focus.
 */
export function TreeDiagram({ tree }: { tree: PageTree }) {
  const { canvas, list, form } = useTreeForm(tree);
  const body = (
    <Figure name={tree.title || words.diagram}>
      <div className="tree-canvas" ref={canvas}>
        <ul className={`tree tree-${form}`} ref={list}>
          {tree.roots.map((node) => (
            <Branch key={node.id} tree={tree.id} node={node} />
          ))}
        </ul>
      </div>
    </Figure>
  );
  const hint = described(tree.roots) && <p className="tree-hint">{words.hint}</p>;
  return tree.title ? (
    <Section className="flow tree-diagram" heading={tree.title} headingClassName="flow-title">
      {hint}
      {body}
    </Section>
  ) : (
    <div className="flow tree-diagram">
      {hint}
      {body}
    </div>
  );
}

function described(nodes: PageTreeNode[]): boolean {
  return nodes.some((node) => node.description.length > 0 || described(node.children));
}

function Branch({ tree, node }: { tree: string; node: PageTreeNode }) {
  return (
    <li className={node.faded ? "tree-item tree-faded" : "tree-item"}>
      <div className="tree-head">
        {node.edge && (
          <span className="tree-edge" lang="ja">
            <InlineText text={node.edge} />
          </span>
        )}
        <Node tree={tree} node={node} />
      </div>
      {node.children.length > 0 && (
        <ul className="tree-children">
          {node.children.map((child) => (
            <Branch key={child.id} tree={tree} node={child} />
          ))}
        </ul>
      )}
    </li>
  );
}

/** A node's label and tags, in a box. */
function Node({ tree, node }: { tree: string; node: PageTreeNode }) {
  const hint = {
    id: `${tree}#${node.id}`,
    title: node.lines.join(" ").replace(/`/g, ""),
    html: node.description.map((item) => `<p>${inlineHtml(item)}</p>`).join(""),
  };
  const trigger = node.description.length > 0 ? hintTrigger(hint).props : {};
  return (
    // The browser breaks a Japanese label between phrases only when it knows the language.
    <div className="tree-node" lang="ja" {...trigger}>
      {node.lines.map((line, index) => (
        <span className="tree-line" key={index}>
          <InlineText text={line} />
        </span>
      ))}
      {node.tags.length > 0 && (
        <span className="tree-tags">
          {node.tags.map((tag) => (
            <span className="tree-tag" key={tag}>
              <InlineText text={tag} />
            </span>
          ))}
        </span>
      )}
    </div>
  );
}
