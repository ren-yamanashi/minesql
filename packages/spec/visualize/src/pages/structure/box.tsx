import {
  CompoundNodeContainer,
  DefaultHandles,
  ElementNodeContainer,
  compoundElementNode,
  elementNode,
} from "@likec4/diagram/custom";
import { createContext, useContext } from "react";
import { href } from "../../route/route";
import { shownSections, type Detail } from "./box-size";
import type { Box, BoxRole } from "./diagram";

type BoxContextValue = { boxes: Box[]; detail: Detail; selected: string | undefined };

export const BoxContext = createContext<BoxContextValue>({ boxes: [], detail: "summary", selected: undefined });

export const roleLabels: Record<BoxRole, string> = {
  module: "このモジュール",
  outside: "ほかのモジュール",
  element: "構成要素",
  attribute: "属性",
};

function useBox(id: string) {
  const { boxes, detail, selected } = useContext(BoxContext);
  const box = boxes.find((candidate) => candidate.id === id);
  return { box, detail, isSelected: box !== undefined && box.role !== "attribute" && box.elementId === selected };
}

function OpenLink({ box }: { box: Box }) {
  if (box.opens === undefined) return null;
  return (
    <a
      className="structure-open nodrag nopan"
      href={href("structure", { view: box.opens })}
      onClick={(event) => event.stopPropagation()}
    >
      中を見る
    </a>
  );
}

function List({ title, names }: { title: string; names: string[] }) {
  if (names.length === 0) return null;
  return (
    <div className="structure-box-section">
      <div className="structure-box-caption">{title}</div>
      <ul>
        {names.map((name) => (
          <li key={name}>{name}</li>
        ))}
      </ul>
    </div>
  );
}

const LeafBox = elementNode(({ nodeProps }) => {
  const { box, detail, isSelected } = useBox(nodeProps.id);
  if (box === undefined) return null;
  const { summary, kinds, attributes } = shownSections(box, detail);
  return (
    <ElementNodeContainer nodeProps={nodeProps}>
      <div
        className={`structure-box structure-box-${box.role}`}
        data-selected={isSelected}
        data-held={box.held !== undefined}
      >
        <div className="structure-box-header">
          {box.held !== undefined && <div className="structure-box-held">{box.held}</div>}
          <div className="structure-box-role">
            <span>{roleLabels[box.role]}</span>
            <OpenLink box={box} />
          </div>
          <div className="structure-box-name">{box.name}</div>
        </div>
        {summary !== undefined && <div className="structure-box-section">{summary}</div>}
        <List title="種類" names={kinds} />
        <List title="属性" names={attributes} />
      </div>
      <DefaultHandles direction={nodeProps.data.viewLayoutDir} />
    </ElementNodeContainer>
  );
});

const FrameBox = compoundElementNode(({ nodeProps }) => {
  const { box, isSelected } = useBox(nodeProps.id);
  if (box === undefined) return null;
  return (
    <CompoundNodeContainer nodeProps={nodeProps}>
      <div className="structure-frame" data-selected={isSelected}>
        <span className="structure-frame-name">{box.name}</span>
        <span className="structure-frame-role">{roleLabels[box.role]}</span>
        {box.held !== undefined && <span className="structure-frame-role">{box.held}</span>}
        <OpenLink box={box} />
      </div>
      <DefaultHandles direction={nodeProps.data.viewLayoutDir} />
    </CompoundNodeContainer>
  );
});

export const boxRenderers = { element: LeafBox, compoundElement: FrameBox };
