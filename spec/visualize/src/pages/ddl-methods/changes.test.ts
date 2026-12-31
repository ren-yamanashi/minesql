import { describe, expect, it } from "vite-plus/test";
import { places } from "../ddl-questions/places";
import { type Change, changes, methodOf, rowKeys, type Way } from "./changes";

const { ruleOf } = places.rules;

const namedOf = ({ exceptionRules, rules }: Change): string[] => [...exceptionRules, ...rules].map(({ rule }) => rule);

/** The way that the words of the model name. */
function wayIn(method: string): Way {
  if (method.startsWith("INSTANT")) return "instant";
  if (method.startsWith("COPY")) return "copy";
  return method.includes("テーブルを作り直す") ? "rebuild" : "in-place";
}

/** Whether the model says that the rule, or the part of it, is not as in MySQL. */
function isUnlikeMySQL(id: string, part?: string): boolean {
  const { differsFromMySQL } = ruleOf(id) as { differsFromMySQL?: boolean | string[] };
  return Array.isArray(differsFromMySQL)
    ? part === undefined || differsFromMySQL.includes(part)
    : differsFromMySQL === true;
}

describe("changes", () => {
  it("モデルの方式の表のすべての行を、モデルの順に 1 度ずつ持つ", () => {
    // WHEN
    const rows = changes.flatMap(({ row }) => (row === undefined ? [] : [row]));

    // THEN
    expect(rows).toEqual(rowKeys);
  });

  it("id は重ならない", () => {
    // WHEN
    const ids = new Set(changes.map(({ id }) => id));

    // THEN
    expect(ids.size).toBe(changes.length);
  });

  it.each(changes.filter(({ row }) => row !== undefined))("$id の方式は、モデルの文が名指す方式と同じ", (change) => {
    // GIVEN
    const method = methodOf(change.row!)!;

    // WHEN
    const way = wayIn(method);

    // THEN
    expect(change.way).toBe(way);
  });

  it.each(changes)("$id の名指す規則は、すべてモデルにある", (change) => {
    // WHEN
    const missing = namedOf(change).filter((id) => ruleOf(id) === undefined);

    // THEN
    expect(missing).toEqual([]);
  });

  it.each(changes)("$id の行か規則がモデルで MySQL と違うなら、MySQL との違いを持つ", (change) => {
    // GIVEN
    const isRowUnlike = change.row !== undefined && isUnlikeMySQL("alter-method", `rows.${change.row}`);
    const isUnlike = isRowUnlike || namedOf(change).some((id) => isUnlikeMySQL(id));

    // WHEN
    const isMarked = change.mysql !== undefined;

    // THEN
    expect(isMarked || !isUnlike).toBe(true);
  });
});
