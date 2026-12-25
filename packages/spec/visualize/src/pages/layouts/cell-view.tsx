import type { CSSProperties } from "react";
import { useRoute } from "../../route/route";
import type { Cell } from "./band";
import { insideOf, layoutHref, nameOf } from "./view";

type Props = {
  layout: string;
  cell: Cell;
  style: CSSProperties;
  selected: boolean;
  /** The piece of a folded field that does not carry the text. */
  continued?: boolean;
  /** The sides on which a folded field goes on in another row. */
  open?: { left: boolean; right: boolean };
};

const arrows = { forward: "後ろへ伸びる →", backward: "← 前へ伸びる" } as const;

/** One field of a band. The whole cell selects the field, and the link at the bottom goes into the layout inside. */
export function CellView({ layout, cell, style, selected, continued = false, open }: Props) {
  const route = useRoute();
  const inside = insideOf(layout, cell.name);
  const classes = [
    "layouts-cell",
    `layouts-kind-${cell.kind}`,
    selected ? "is-selected" : "",
    open?.left ? "is-open-left" : "",
    open?.right ? "is-open-right" : "",
  ];
  return (
    <div className={classes.join(" ")} style={style}>
      <a
        className="layouts-cell-main"
        href={layoutHref(route, layout, cell.name)}
        aria-current={selected ? "true" : undefined}
        title={`${cell.name}: ${cell.size}`}
      >
        {continued ? (
          <span className="layouts-cell-size">{cell.name} (続き)</span>
        ) : (
          <>
            <span className="layouts-cell-name">{cell.name}</span>
            <span className="layouts-cell-size">{cell.size}</span>
            {cell.grows && <span className="layouts-cell-size">{arrows[cell.grows]}</span>}
            {cell.when && <span className="layouts-when">条件つき</span>}
          </>
        )}
      </a>
      {!continued &&
        inside.map(({ child, part, via }) => (
          <a key={child} className="layouts-inside" href={layoutHref(route, child)} title={`${nameOf(child)} を開く`}>
            {part === undefined && via === undefined ? "中を開く" : "一部を開く"}
          </a>
        ))}
    </div>
  );
}
