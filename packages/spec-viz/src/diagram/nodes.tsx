import {
  CompoundNodeContainer,
  compoundElementNode,
  DefaultHandles,
  ElementData,
  ElementNodeContainer,
  ElementShape,
  elementNode,
  type NodeRenderers,
  useCurrentView,
} from "likec4/react";
import { type MarkdownOrString, RichText } from "likec4/core/types";
import { createContext, type RefObject, useContext, useRef } from "react";
import { fadedColorName, fadedStyle } from "../../c4/colors.ts";
import { titleText } from "../ui/diagram-text.ts";
import { useNodeHint } from "../ui/hint.ts";

interface HoverData {
  id: string;
  title: string;
  hovered?: boolean | undefined;
  description?: MarkdownOrString | null | undefined;
}

/** Shows the description while LikeC4 marks the node as hovered, and while the node has the focus. */
function useDescriptionOnHover(data: HoverData, ref: RefObject<HTMLElement | null>) {
  const { id, title, hovered, description } = data;
  const text = RichText.from(description);
  useNodeHint(ref, text.isEmpty ? undefined : { id, title: titleText(title), html: text.html }, hovered === true);
}

/** The element of the diagram the reader has chosen to see its section below the diagram, by its fqn. */
export const ChosenElement = createContext<string | undefined>(undefined);

// Inline: LikeC4 draws the diagram in a shadow root, which the page's stylesheets do not reach. A ring in the module's
// color tells which element's section is below the diagram.
const chosenStyle = { outline: "0.1875rem solid var(--accent)", outlineOffset: "0.25rem", borderRadius: "0.375rem" };

// A box faded in the color of the frame it is inside (an element not faded) has nearly the frame's fill, and in the
// dark scheme no shadow tells it from the frame.
const nestedFadedStyle = { outline: "1px solid var(--text-muted)", borderRadius: "0.375rem" };

// The page breaks Japanese between phrases, but a box's title is often one long phrase of katakana (コネクションハンド
// ラー) wider than the box, which LikeC4 balances over its lines when it may break between any two characters. The texts
// break a title where it should break (`titles`).
const titleBreakStyle = { wordBreak: "normal", overflowWrap: "normal" } as const;

// The title and technology only: the description is shown on hover, so that the titles stay large on the overview.
const Element = elementNode(({ nodeProps }) => {
  const ref = useRef<HTMLDivElement>(null);
  useDescriptionOnHover(nodeProps.data, ref);
  const chosen = useContext(ChosenElement) === nodeProps.data.id;
  const parent = useCurrentView().nodes.find((node) => node.id === nodeProps.parentId);
  const nested = parent && nodeProps.data.color === fadedColorName(parent.color) ? nestedFadedStyle : {};
  return (
    <ElementNodeContainer
      nodeProps={nodeProps}
      ref={ref}
      style={{ ...fadedStyle(nodeProps.data.color), ...nested, ...titleBreakStyle, ...(chosen ? chosenStyle : {}) }}
    >
      <ElementShape {...nodeProps} />
      <ElementData.Root data={nodeProps.data}>
        <ElementData.Content>
          <ElementData.Title data={nodeProps.data} />
          <ElementData.Technology data={nodeProps.data} />
        </ElementData.Content>
      </ElementData.Root>
      <DefaultHandles direction={nodeProps.data.viewLayoutDir} />
    </ElementNodeContainer>
  );
});

// LikeC4's compound title is 15px, below 12px on the overview at the zoom that fits it to the screen; its node data
// has no description, which the view's node has. LikeC4 also capitalizes the title, which would turn the specification's
// names (X Plugin) into other words. A line break of the title (`titles` of the texts) breaks its line.
const compoundTitleStyle = { fontSize: 18, textTransform: "none", whiteSpace: "pre-line" } as const;

const Compound = compoundElementNode(({ nodeProps }) => {
  const ref = useRef<HTMLDivElement>(null);
  const node = useCurrentView().nodes.find((candidate) => candidate.id === nodeProps.data.id);
  useDescriptionOnHover({ ...nodeProps.data, description: node?.description }, ref);
  return (
    <CompoundNodeContainer nodeProps={nodeProps}>
      <div ref={ref} className="likec4-compound-title-container">
        <div className="likec4-compound-title" style={compoundTitleStyle}>
          {nodeProps.data.title}
        </div>
      </div>
      <DefaultHandles direction={nodeProps.data.viewLayoutDir} />
    </CompoundNodeContainer>
  );
});

export const nodeRenderers: NodeRenderers = { element: Element, compoundElement: Compound };
