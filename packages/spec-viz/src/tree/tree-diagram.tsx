import { useState } from "react";
import texts from "virtual:ui-texts";
import type { PageTree, PageTreeNode } from "../../site/trees.ts";
import { useJoinsFrom, useJoinsOf, useLit } from "../join/join-context.tsx";
import { inlineHtml } from "../layout/field-html.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { Figure } from "../ui/figure.tsx";
import { hintTrigger } from "../ui/hint.ts";
import { bothTriggers, pointTrigger } from "../ui/point-trigger.ts";
import { Section } from "../ui/section.tsx";
import { useTreeForm } from "./tree-form.ts";

const words = texts.trees;

/** How the nodes of a tree take part in the joins of the page (see site/joins.ts). */
interface NodeJoins {
  /** The nodes that light items of other drawings while pointed at. */
  sources: Set<string>;
  /** The nodes an item of another drawing lights. */
  lit: Set<string>;
  point: (node: string, pointed: boolean) => void;
}

/**
 * The nodes of a tree from the top down, each with its tags and with the label of the line from its parent; a faded
 * node pale, its line dashed. The children of a node are spread side by side under it when the tree fits the width,
 * and else run down indented under it. A node with a description shows it on hover and focus. A node that lights
 * items of other drawings of the page lights them on hover and focus.
 */
export function TreeDiagram({ tree }: { tree: PageTree }) {
  const { canvas, list, form } = useTreeForm(tree);
  const [pointed, setPointed] = useState<string>();
  useJoinsFrom(tree.id, pointed);
  const joins: NodeJoins = {
    sources: new Set(useJoinsOf(tree.id).flatMap((join) => Object.keys(join.lights))),
    lit: useLit(tree.id),
    point: (node, on) => setPointed((old) => (on ? node : old === node ? undefined : old)),
  };
  const body = (
    <Figure name={tree.title || words.diagram}>
      <div className="tree-canvas" ref={canvas} data-join={tree.id}>
        <ul className={`tree tree-${form}`} ref={list}>
          {tree.roots.map((node) => (
            <Branch key={node.id} tree={tree.id} node={node} joins={joins} />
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

function Branch({ tree, node, joins }: { tree: string; node: PageTreeNode; joins: NodeJoins }) {
  return (
    <li className={node.faded ? "tree-item tree-faded" : "tree-item"}>
      <div className="tree-head">
        {node.edge && (
          <span className="tree-edge" lang="ja">
            <InlineText text={node.edge} />
          </span>
        )}
        <Node tree={tree} node={node} joins={joins} />
      </div>
      {node.children.length > 0 && (
        <ul className="tree-children">
          {node.children.map((child) => (
            <Branch key={child.id} tree={tree} node={child} joins={joins} />
          ))}
        </ul>
      )}
    </li>
  );
}

/** A node's label and tags, in a box. */
function Node({ tree, node, joins }: { tree: string; node: PageTreeNode; joins: NodeJoins }) {
  const hint = {
    id: `${tree}#${node.id}`,
    title: node.lines.join(" ").replace(/`/g, ""),
    html: node.description.map((item) => `<p>${inlineHtml(item)}</p>`).join(""),
  };
  const hinted = node.description.length > 0 ? hintTrigger(hint).props : {};
  const pointed = joins.sources.has(node.id) ? pointTrigger((on) => joins.point(node.id, on)) : {};
  const trigger = bothTriggers(hinted, pointed);
  const lit = joins.lit.has(node.id);
  return (
    // The browser breaks a Japanese label between phrases only when it knows the language.
    <div
      className={lit ? "tree-node join-lit" : "tree-node"}
      lang="ja"
      {...(lit ? { "data-join-item": node.id } : {})}
      {...trigger}
    >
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
