import { memo } from "react";
import { BlockLevel } from "./block-level";
import { type At, blockOfName, LISTS, type ListName, titleOf } from "./levels";
import { ListLevel } from "./list-level";
import { PoolLevel } from "./pool-level";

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
