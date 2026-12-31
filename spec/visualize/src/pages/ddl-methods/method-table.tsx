import { Fragment } from "react";
import { places } from "../ddl-questions/places";
import "../rules/tables.css";
import { type Change, changes, methodOf, rowsOf } from "./changes";

/** The text of the model with what it puts between backquotes as code. */
export function Coded({ text }: { text: string }) {
  return text
    .split("`")
    .map((part, at) => (at % 2 === 1 ? <code key={at}>{part}</code> : <Fragment key={at}>{part}</Fragment>));
}

/** What the change is, as the model names it. */
export function nameOf({ row, rules }: Change): string {
  if (row !== undefined) return row;
  const rule = places.rules.ruleOf(rules[0].rule);
  if (rule?.shape !== "invariant") throw new Error(`no statement of a change in no row: ${rules[0].rule}`);
  return rule.statement;
}

function Way({ change: { row, way, made } }: { change: Change }) {
  if (row === undefined || way === undefined) return null;
  return (
    <>
      <td className="ddl-methods-way">
        <Coded text={methodOf(row) ?? ""} />
      </td>
      <td>{rowsOf[way]}</td>
      <td>{made ?? "なし"}</td>
    </>
  );
}

type Props = { chosen: Change; hrefOf: (id: string) => string };

/** Every kind of change with its way, what it rewrites and makes, and when it takes another way. */
export function MethodTable({ chosen, hrefOf }: Props) {
  return (
    <table className="rules-table ddl-methods-table">
      <thead>
        <tr>
          <th>変更の種類</th>
          <th>方式</th>
          <th>テーブルの行</th>
          <th>新しく作るもの</th>
          <th>この方式にならない場合</th>
        </tr>
      </thead>
      <tbody>
        {changes.map((change) => (
          <tr
            key={change.id}
            className={change.way === undefined ? undefined : `is-${change.way}`}
            aria-current={change.id === chosen.id ? "true" : undefined}
          >
            <th colSpan={change.way === undefined ? 4 : 1}>
              <a href={hrefOf(change.id)}>
                <Coded text={nameOf(change)} />
              </a>
            </th>
            <Way change={change} />
            <td>
              {change.exceptions.map((text) => (
                <p key={text}>{text}</p>
              ))}
              {change.mysql !== undefined && (
                <p>
                  <span className="ddl-methods-mark">MySQL との違い</span>
                  MySQL は、{change.mysql.short}
                </p>
              )}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
