import { operationOf } from "./model-text";
import { classOf } from "./row-view";
import type { Request } from "./simulate/trace";
import "./border-view.css";

type CarriedProps = { label: string; of?: string; here?: string; isNot?: boolean };

/** What the model says that the operation takes or gives, over what this request has. */
function Carried({ label, of, here, isNot = false }: CarriedProps) {
  return (
    <div className={classOf(isNot && "is-not")}>
      <dt>{label}</dt>
      <dd>
        {here === of ? undefined : of}
        {here !== undefined && <strong>{here}</strong>}
      </dd>
    </div>
  );
}

function Crossing({ request: { name, takes, gives } }: { request: Request }) {
  const operation = operationOf(name);
  const isEnd = gives?.isEnd ?? false;
  return (
    <>
      <div className="boundary-arrow is-asked">
        <p>
          <small>要求</small>
          <strong className="boundary-operation">{name}</strong>
        </p>
        {takes !== undefined && (
          <dl>
            <Carried label="受け取るもの" of={operation?.takes} here={takes} />
          </dl>
        )}
      </div>
      {gives !== undefined && (
        <div className={classOf("boundary-arrow is-given", isEnd && "is-end")}>
          <p>
            <small>返る</small>
          </p>
          <dl>
            <Carried label="返すもの" of={operation?.gives} here={isEnd ? undefined : gives.text} isNot={isEnd} />
            {operation !== undefined && (
              <Carried label="返すエラー" of={operation.errors} here={isEnd ? gives.text : undefined} isNot={!isEnd} />
            )}
          </dl>
        </div>
      )}
    </>
  );
}

/** The border, with the request and the answer across it. */
export function BorderView({ request, isInside }: { request?: Request; isInside: boolean }) {
  return (
    <section className="boundary-border">
      <h3>境界</h3>
      {request === undefined ? (
        <p className="boundary-quiet">
          {isInside
            ? "この時点では、何も線をまたがない (ストレージエンジンの中の処理)"
            : "この時点では、何も線をまたがない (サーバーの中の処理)"}
        </p>
      ) : (
        <Crossing request={request} />
      )}
    </section>
  );
}
