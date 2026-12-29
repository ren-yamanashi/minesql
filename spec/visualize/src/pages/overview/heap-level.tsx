import { useId } from "react";
import { FIRST_HEAP_NUMBER } from "../operate/node/node-page";
import type { TreeNode } from "../operate/tree";
import { PartLabel } from "./hint";
import { Part } from "./part";
import { keyText, nodePageOf } from "./sample";

const TOP = 124;
const STEP = 150;
const HEIGHT = 80;

/** The records in the order in which they got their places, with the places that removed ones left. */
export function HeapLevel({ node }: { node: TreeNode }) {
  const id = useId();
  const { records, allocated, free } = nodePageOf(node);
  return (
    <svg className="overview-figure is-node" width="1120" height="340" aria-label="レコードの領域">
      <defs>
        <marker id={id} viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">
          <path d="M 0 0 L 8 4 L 0 8 z" />
        </marker>
      </defs>
      <path className="overview-line" d={`M 2 ${TOP - 22} H ${allocated * STEP}`} markerEnd={`url(#${id})`} />
      <text x="2" y={TOP - 32}>
        場所を確保した順
      </text>
      {Array.from({ length: allocated }, (_, at) => {
        const record = records.find(({ heapNumber }) => heapNumber === at + FIRST_HEAP_NUMBER);
        return (
          <Part
            key={at}
            x={2 + at * STEP}
            y={TOP}
            width={STEP}
            height={HEIGHT}
            kind={record === undefined ? "is-removed" : "is-record"}
          >
            <text className="is-middle" x={STEP / 2} y={HEIGHT / 2 + 5}>
              {record === undefined ? "削除で空いた領域" : keyText(record.key)}
            </text>
          </Part>
        );
      })}
      {free.length > 0 && (
        <>
          <path
            className="overview-line"
            d={`M ${2 + (free[0] - FIRST_HEAP_NUMBER + 0.5) * STEP} ${TOP + HEIGHT + 40} v -36`}
            markerEnd={`url(#${id})`}
          />
          <PartLabel
            x={2 + (free[0] - FIRST_HEAP_NUMBER + 0.5) * STEP}
            y={TOP + HEIGHT + 54}
            part="削除で空いたレコードのリスト"
            isCentered
          />
        </>
      )}
    </svg>
  );
}
