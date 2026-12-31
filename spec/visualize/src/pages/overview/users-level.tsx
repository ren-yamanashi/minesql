import { useId } from "react";
import { btreeModel } from "../../model/model";
import { href } from "../../route/route";
import { elementName } from "../rules/model";
import { indexBox, size, world } from "./map/scene";
import { Part } from "./part";
import "./users-level.css";

const { relations, responsibilities } = btreeModel;

type Use = {
  relation: { from: string; to: string; label: string };
  /** What the model says the user does, when it says more than the line between the two. */
  text?: string;
  /** The page that shows the user asking. */
  page?: string;
};

/** What asks the B+Tree for something. */
const users: Use[] = [
  { relation: relations["open-table-cursor"], page: href("operate") },
  { relation: relations["purge-cursor"], page: href("questions", { q: "purge" }) },
  { relation: relations["rollback-cursor"], page: href("questions", { q: "removed-by", case: "rollback" }) },
  { relation: relations["ddl-index"] },
  { relation: relations["optimizer-index"], page: href("questions", { q: "row-estimate" }) },
  { relation: relations["statistics-node"], text: responsibilities.statistics.text },
];

/** What the B+Tree asks for something. */
const used: Use[] = [{ relation: relations["btree-tablespace"] }, { relation: relations["btree-buffer"] }];

const BOX = { width: 170, height: 40 };
const EDGE = 12;
const TOP = world.y + EDGE;
const BOTTOM = world.y + world.height - EDGE - BOX.height;
const FLOOR = indexBox.y + indexBox.height;
/** Where the line leaves or reaches a box, from the left of the box. */
const LINE = 22;

const pitchOf = (count: number): number => indexBox.width / count;

type RowProps = { uses: Use[]; marker: string; isUser: boolean };

/** The boxes of one side of the B+Tree, each with the line between it and the B+Tree. */
function Row({ uses, marker, isUser }: RowProps) {
  const pitch = pitchOf(isUser ? uses.length : 4);
  const left = isUser ? indexBox.x : indexBox.x + (indexBox.width - pitch * uses.length) / 2;
  const [y, from, to] = isUser ? [TOP, TOP + BOX.height, indexBox.y + 2] : [BOTTOM, FLOOR - 2, BOTTOM - 2];
  return uses.map(({ relation, text, page }, at) => {
    const x = left + at * pitch + 16;
    const [other, target] = isUser ? [relation.from, relation.to] : [relation.to, undefined];
    return (
      <g key={other}>
        <Part x={x} y={y} {...BOX} href={page}>
          <text className="is-middle" x={BOX.width / 2} y={BOX.height / 2 + 5}>
            {elementName(other)}
          </text>
        </Part>
        <path d={`M ${x + LINE} ${from} V ${to}`} markerEnd={`url(#${marker})`} />
        <foreignObject
          className="overview-users-label"
          x={x + LINE + 12}
          y={Math.min(from, to) + 6}
          width={pitch - LINE - 40}
          height={Math.abs(to - from) - 8}
        >
          <div>
            {target !== undefined && <b>{elementName(target)}</b>}
            {text ?? relation.label}
          </div>
        </foreignObject>
      </g>
    );
  });
}

/** What uses the B+Tree, above it, and what the B+Tree uses, below it. */
export function UsersLevel() {
  const id = useId();
  return (
    <svg
      className="overview-names overview-users"
      viewBox={`0 0 ${size.width} ${size.height}`}
      aria-label="B+Tree を使う処理と、B+Tree が使うモジュール"
    >
      <defs>
        <marker id={id} viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">
          <path d="M 0 0 L 8 4 L 0 8 z" />
        </marker>
      </defs>
      <Row uses={users} marker={id} isUser />
      <Row uses={used} marker={id} isUser={false} />
    </svg>
  );
}
