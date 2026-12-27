import "./estimate.css";

type Props = { pages: number; counted: number; read: number };

/** The rows between the ends, taken from the pages that were read. */
export function Estimate({ pages, counted, read }: Props) {
  return (
    <dl className="estimate">
      <dt>間のページ</dt>
      <dd>{pages}</dd>
      <dt>読んだページ</dt>
      <dd>{read}</dd>
      <dt>そこにあったレコード</dt>
      <dd>{counted}</dd>
      <dt>見積もり</dt>
      <dd>
        {pages} × {counted} / {read} = <strong>{Math.floor((pages * counted) / read)}</strong>
      </dd>
    </dl>
  );
}
