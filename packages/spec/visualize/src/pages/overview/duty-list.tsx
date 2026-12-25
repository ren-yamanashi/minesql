import { useEffect, useRef } from "react";
import { hrefWith, useRoute } from "../../route/route";
import type { Duty } from "./duties";
import { DutyDetail } from "./duty-detail";

/** How much of each responsibility is on the screen before the reader opens one. */
export type Amount = "names" | "sentences" | "all";

type Props = { duties: Duty[]; amount: Amount; opened: string | null };

function DutyRow({ duty, amount, isOpened }: { duty: Duty; amount: Amount; isOpened: boolean }) {
  const route = useRoute();
  const row = useRef<HTMLLIElement>(null);
  useEffect(() => {
    if (isOpened) row.current?.scrollIntoView({ block: "nearest" });
  }, [isOpened]);

  const owners = duty.owners.map((owner) => owner.name).join("、");
  const head = (
    <>
      <span className="overview-duty-name">{duty.name}</span>
      {amount !== "names" && duty.text !== undefined && <span className="overview-duty-text">{duty.text}</span>}
      {owners !== "" && <span className="overview-duty-owner">→「{owners}」が担う</span>}
    </>
  );
  const isInline = amount === "all" || (amount === "sentences" && isOpened);
  return (
    <li ref={row} className="overview-duty" data-opened={isOpened || undefined}>
      {amount === "all" ? (
        <div className="overview-duty-head">{head}</div>
      ) : (
        <a
          className="overview-duty-head"
          href={hrefWith(route, { responsibility: isOpened ? undefined : duty.id })}
          aria-expanded={isOpened}
        >
          {head}
        </a>
      )}
      {isInline && <DutyDetail duty={duty} />}
    </li>
  );
}

export function DutyList({ duties, amount, opened }: Props) {
  return (
    <ul className="overview-duties">
      {duties.map((duty) => (
        <DutyRow key={duty.id} duty={duty} amount={amount} isOpened={duty.id === opened} />
      ))}
    </ul>
  );
}
