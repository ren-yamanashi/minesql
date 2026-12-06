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
import { type RefObject, useEffect, useRef } from "react";
import { fadedStyle } from "../../c4/colors.ts";
import { hideHovered, showHovered } from "./hover.ts";

interface HoverData {
  id: string;
  title: string;
  hovered?: boolean | undefined;
  description?: MarkdownOrString | null | undefined;
}

/** Shows the description while LikeC4 marks the node as hovered. */
function useDescriptionOnHover(data: HoverData, ref: RefObject<HTMLElement | null>) {
  const { id, title, hovered, description } = data;
  useEffect(() => {
    const element = ref.current;
    const text = RichText.from(description);
    if (!hovered || !element || text.isEmpty) return undefined;
    showHovered({ id, title, html: text.html, rect: element.getBoundingClientRect() });
    return () => hideHovered(id);
  }, [id, title, hovered, description, ref]);
}

// The title and technology only: the description is shown on hover, so that the titles stay large on the overview.
const Element = elementNode(({ nodeProps }) => {
  const ref = useRef<HTMLDivElement>(null);
  useDescriptionOnHover(nodeProps.data, ref);
  return (
    <ElementNodeContainer nodeProps={nodeProps} ref={ref} style={fadedStyle(nodeProps.data.color)}>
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
// names (X Plugin) into other words.
const compoundTitleStyle = { fontSize: 18, textTransform: "none" } as const;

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
