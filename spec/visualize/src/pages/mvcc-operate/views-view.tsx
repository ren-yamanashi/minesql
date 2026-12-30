import { focusClass } from "./appearance";
import { judge, type ReadView } from "./read-view";
import type { SessionId } from "./scale";
import type { Server } from "./server";
import type { Focus } from "./simulate/trace";

type Props = { server: Server; focus: Focus };

function OneView({ name, view, ids, isFocused }: { name: string; view: ReadView; ids: number[]; isFocused: boolean }) {
  const { creator, visibleBelow, hiddenFrom, active, numberLimit } = view;
  return (
    <li className={`mvcc-view${focusClass(isFocused)}`}>
      <h4>{name}</h4>
      <ol>
        {ids.map((id) => (
          <li key={id} className={judge(view, id).isVisible ? "is-seen" : "is-hidden"}>
            {id}
          </li>
        ))}
      </ol>
      <p>
        <span>必ず見える上限 {visibleBelow}</span>
        <span>見えない下限 {hiddenFrom}</span>
        <span>進行中の ID [{active.join(", ")}]</span>
        <span>作ったトランザクションの ID {creator === 0 ? "無し" : creator}</span>
        <span>トランザクション番号の下限 {numberLimit}</span>
      </p>
    </li>
  );
}

/** Every open Read View and the one of the purge on one scale of the transaction IDs. */
export function ViewsView({ server: { sessions, viewOrder, purgeView, counter }, focus }: Props) {
  const open = viewOrder.flatMap((session): { session: SessionId; view: ReadView }[] => {
    const view = sessions[session]?.view;
    return view === undefined ? [] : [{ session, view }];
  });
  // One ID that every view sees, and then all up to the next one
  const first = Math.min(purgeView.visibleBelow, ...open.map(({ view }) => view.visibleBelow)) - 1;
  const ids = Array.from({ length: counter - first + 1 }, (_, at) => first + at);
  return (
    <section>
      <h3>
        Read View{" "}
        <small>
          古い順。目盛りはトランザクション ID で、次に払い出す値の {counter} まで。トランザクション番号になった値も並ぶ
        </small>
      </h3>
      <ul className="mvcc-views">
        {open.map(({ session, view }) => (
          <OneView
            key={session}
            name={`セッション ${session}`}
            view={view}
            ids={ids}
            isFocused={focus.views?.includes(session) ?? false}
          />
        ))}
        <OneView name="パージ用" view={purgeView} ids={ids} isFocused={focus.views?.includes("purge") ?? false} />
      </ul>
    </section>
  );
}
