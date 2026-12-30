import type { ReactNode } from "react";
import { type Name, NAMES } from "./scale";
import type { Server } from "./server";
import type { Focus, Part } from "./simulate/trace";

type Props = { server: Server; focus: Focus };

/** The values that the counter gave out last, as many as fit in a line. */
const SHOWN = 8;

const focusClass = (isFocused: boolean | undefined): string => (isFocused ? " is-focused" : "");

/** The color of the transaction that has the ID or the number now, which is gone once the transaction ends. */
function colorOf({ transactions }: Server, name: Name, value: number): string {
  const { id, number } = transactions[name];
  return id === value || number === value ? `is-by-${name}` : "is-ended";
}

export function CounterView({ server, focus }: Props) {
  const { given, counter, page } = server;
  return (
    <section>
      <h3>
        ID のカウンタ <small>左から、払い出した順。新しい {SHOWN} 個までを示す</small>
      </h3>
      <div className="trx-counter">
        <ol className={`trx-values${focusClass(focus.parts?.includes("counter"))}`}>
          {given.slice(-SHOWN).map(({ value, use, by }) => (
            <li key={value} className={colorOf(server, by, value)}>
              <b>{value}</b>
              <span>{`${by} の${use === "ID" ? " ID" : use}`}</span>
            </li>
          ))}
          <li className="is-next">
            <b>{counter}</b>
            <span>次の値</span>
          </li>
        </ol>
        <p className={`trx-page${focusClass(focus.parts?.includes("page"))}`}>
          トランザクションシステムのページ
          <b>{page ?? "まだ書いていない"}</b>
        </p>
      </div>
    </section>
  );
}

function PartView({
  title,
  part,
  focus,
  children,
}: {
  title: string;
  part: Part;
  focus: Focus;
  children: ReactNode[];
}) {
  return (
    <div className={`trx-part${focusClass(focus.parts?.includes(part))}`}>
      <h4>{title}</h4>
      {children.length === 0 ? <p>空</p> : <ol>{children}</ol>}
    </div>
  );
}

export function ActiveListView({ server, focus }: Props) {
  const { ids, table, numbers } = server;
  const ownerOf = (id: number): Name | undefined => NAMES.find((name) => server.transactions[name].id === id);
  return (
    <section>
      <h3>進行中の読み書きのトランザクションの一覧</h3>
      <div className="trx-list">
        <PartView title="ID の配列" part="ids" focus={focus}>
          {ids.map((id) => (
            <li key={id} className={`is-by-${ownerOf(id)}`}>
              {id}
            </li>
          ))}
        </PartView>
        <PartView title="ID から引く表" part="table" focus={focus}>
          {table.map(({ id, name }) => (
            <li key={id} className={`is-by-${name}`}>
              {id} → {name}
            </li>
          ))}
        </PartView>
        <PartView title="番号の一覧" part="numbers" focus={focus}>
          {numbers.map(({ number, name }) => (
            <li key={number} className={`is-by-${name}`}>
              {number} ({name})
            </li>
          ))}
        </PartView>
      </div>
    </section>
  );
}

export function ViewsView({ server, focus }: Props) {
  const open = NAMES.flatMap((name) => {
    const { view } = server.transactions[name];
    return view === undefined ? [] : [{ name, view }];
  });
  return (
    <section>
      <h3>
        Read View <small>作った時点で、ID の配列とトランザクション番号の下限をコピーしたもの</small>
      </h3>
      {open.length === 0 && <p className="trx-none">開いている Read View は無い</p>}
      <ul className="trx-views">
        {open.map(({ name, view: { creator, active, hiddenFrom, numberLimit } }) => (
          <li key={name} className={`is-by-${name}${focusClass(focus.views?.includes(name))}`}>
            <strong>{name}</strong>
            <span>{active.length === 0 ? "コピーした ID は無い" : `コピーした ID ${active.join("、")}`}</span>
            <span>見えない下限 {hiddenFrom}</span>
            <span>トランザクション番号の下限 {numberLimit}</span>
            <span>作成者の ID {creator}</span>
          </li>
        ))}
      </ul>
    </section>
  );
}
