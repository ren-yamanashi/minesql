import type { ReactNode } from "react";
import { attributesOf } from "../buffer-operate/block-detail";
import { blockOf, isDirty } from "../buffer-operate/pool";
import { type Axis, type Choice, IO, LATCHES, lsnAxis, STATES, timeAxis } from "./block-figure";
import { hintOf } from "./hinted-name";
import { pool } from "./levels";
import "./block-level.css";

const AXIS = { width: 630, height: 88, left: 10, right: 620, y: 40 };

const xOf = (at: number): number => AXIS.left + at * (AXIS.right - AXIS.left);

function Choices({
  choices,
  current,
  isOrdered = false,
}: {
  choices: Choice[];
  current?: string;
  isOrdered?: boolean;
}) {
  return (
    <ol className={`block-choices${isOrdered ? " is-ordered" : ""}`}>
      {choices.map(({ name, note }) => (
        <li key={name} className={name === current ? "is-current" : undefined}>
          <b>{name}</b>
          {note !== undefined && <small>{note}</small>}
        </li>
      ))}
    </ol>
  );
}

function AxisView({ axis: { marks, span }, label }: { axis: Axis; label: string }) {
  if (marks.length === 0) return <span className="block-none">–</span>;
  return (
    <svg className="block-axis" viewBox={`0 0 ${AXIS.width} ${AXIS.height}`} width={AXIS.width} aria-label={label}>
      <path className="block-axis-line" d={`M${AXIS.left} ${AXIS.y} H${AXIS.right}`} />
      {span !== undefined && (
        <>
          <path className="block-axis-span" d={`M${xOf(span.from)} ${AXIS.y} H${xOf(span.to)}`} />
          <text className="is-span" x={(xOf(span.from) + xOf(span.to)) / 2} y={AXIS.y - 14}>
            {span.text}
          </text>
        </>
      )}
      {marks.map(({ at, value, name, effect }) => (
        <g key={value}>
          <path className="block-axis-mark" d={`M${xOf(at)} ${AXIS.y - 7} v14`} />
          <text className="is-value" x={xOf(at)} y={AXIS.y - 14}>
            {value}
          </text>
          <text className="is-name" x={xOf(at)} y={AXIS.y + 24}>
            {name}
          </text>
          <text x={xOf(at)} y={AXIS.y + (name === undefined ? 24 : 42)}>
            {effect}
          </text>
        </g>
      ))}
    </svg>
  );
}

function Field({ names, children }: { names: string[]; children: ReactNode }) {
  return (
    <div>
      <dt>
        {names.map((name) => (
          <span key={name}>
            {name}
            {hintOf(name)}
          </span>
        ))}
      </dt>
      <dd>{children}</dd>
    </div>
  );
}

/** Inside a block: the page it holds, and what it has besides the page, each drawn with the values it can have. */
export function BlockLevel({ id }: { id: number }) {
  const block = blockOf(pool, id);
  const values = new Map(attributesOf(block, false));
  return (
    <div className="block-figure">
      <div className={`block-page${block.page === undefined ? " is-empty" : isDirty(block) ? " is-dirty" : ""}`}>
        <span>入っているページの ID{hintOf("入っているページの ID")}</span>
        <b>{values.get("入っているページの ID")}</b>
        <small>ページ 1 枚分のメモリの枠</small>
      </div>
      <dl className="block-fields">
        <Field names={["状態"]}>
          <Choices choices={STATES} current={values.get("状態")} isOrdered />
        </Field>
        <Field names={["I/O の状態"]}>
          <Choices choices={IO} current={values.get("I/O の状態")} />
        </Field>
        <Field names={["ラッチ"]}>
          <Choices choices={LATCHES} current={values.get("ラッチ")} />
        </Field>
        <Field names={["Pin"]}>
          <b className="block-count">{values.get("Pin")}</b>
        </Field>
        <Field names={["最初にアクセスした時刻"]}>
          <AxisView axis={timeAxis(block)} label="最初にアクセスした時刻" />
        </Field>
        <Field names={["最初の変更の LSN", "最新の変更の LSN"]}>
          <AxisView axis={lsnAxis(block)} label="変更の LSN" />
        </Field>
      </dl>
    </div>
  );
}
