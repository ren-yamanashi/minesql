import { memo } from "react";
import { attributesOf } from "../buffer-operate/block-detail";
import { blockOf } from "../buffer-operate/pool";
import { type At, blockOfName, LISTS, type ListName, pool, titleOf } from "./levels";
import { ListLevel } from "./list-level";
import { partTexts } from "./parts";
import { PoolLevel } from "./pool-level";

/** Inside a block: what it holds besides its page, with the values of this block. */
function BlockLevel({ id }: { id: number }) {
  return (
    <>
      <p className="buffer-level-lead">{partTexts["ブロック"]}</p>
      <table className="buffer-attributes">
        <thead>
          <tr>
            <th>属性</th>
            <th>このブロックの値</th>
            <th>説明</th>
          </tr>
        </thead>
        <tbody>
          {attributesOf(blockOf(pool, id), false).map(([name, value]) => (
            <tr key={name}>
              <th>{name}</th>
              <td>{value}</td>
              <td>{partTexts[name]}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  );
}

function Content({ place }: At) {
  const [, list, last = ""] = place;
  const block = blockOfName(last);
  if (block !== undefined) return <BlockLevel id={block} />;
  return LISTS.includes(list as ListName) ? <ListLevel list={list as ListName} /> : <PoolLevel />;
}

/** Drawn again only for another place, since the map moves many times a second. */
export const Sheet = memo(
  function Sheet({ place }: At) {
    return (
      <>
        <h2>{titleOf(place)}</h2>
        <Content place={place} />
      </>
    );
  },
  (before, after) => before.place.join("/") === after.place.join("/"),
);
