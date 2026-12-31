import { memo } from "react";
import { BlockLevel } from "./block-level";
import { CheckpointLevel } from "./checkpoint-level";
import { DoublewriteLevel } from "./doublewrite-level";
import { CountLevel } from "./count-level";
import { type At, blockOfName, COUNT, DOUBLEWRITE, LISTS, type ListName, titleOf } from "./levels";
import { ListLevel } from "./list-level";
import { PoolLevel } from "./pool-level";

function Content({ place }: At) {
  const [root, list, last = ""] = place;
  if (root === DOUBLEWRITE) return <DoublewriteLevel />;
  if (list === COUNT) return <CountLevel />;
  const block = blockOfName(last);
  if (block !== undefined) return <BlockLevel id={block} />;
  if (!LISTS.includes(list as ListName)) return <PoolLevel />;
  return (
    <>
      <ListLevel list={list as ListName} />
      {list === "flush" && <CheckpointLevel />}
    </>
  );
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
