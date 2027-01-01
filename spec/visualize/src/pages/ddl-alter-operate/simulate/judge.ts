import type { RuleRef } from "../../operate/model-text";
import { COLUMN_LIMIT, ROW_LIMIT, type Type, VERSION_LIMIT } from "../scale";
import { columnOf, currentColumns, maxBytes, maxRecord, maxSize, type Table } from "../server";
import { type Change, changeText, type Method, METHOD_TEXTS, type Statement } from "../statement";
import { ruleRef, type Trace } from "./trace";

type Judgment = ({ method: Method } | { error: string }) & { note: string; rules: RuleRef[] };

const has = (changes: readonly Change[], kind: Change["kind"]): boolean => changes.some((one) => one.kind === kind);

const byRow = (row: number, method: Method, note = `${METHOD_TEXTS[method]} でできる`): Judgment => ({
  method,
  note,
  rules: [ruleRef("alter-method", `rows.${row}`)],
});

function judgeType(from: Type, to: Type): Judgment {
  if (from.kind === "INT" || to.kind === "INT") return byRow(6, "copy", "型が変わるので、COPY でしかできない");
  const [before, after] = [from, to].map(({ length }) => maxBytes(length));
  const sizes = `最大のバイト数が ${before} から ${after} になる。`;
  if (after < before)
    return {
      method: "copy",
      note: `${sizes}縮めるので、COPY でしかできない`,
      rules: [ruleRef("varchar-length", "rows.1")],
    };
  if (before <= 255 && after >= 256)
    return {
      method: "copy",
      note: `${sizes}長さを表すバイト数が 1 から 2 に変わるので、COPY でしかできない`,
      rules: [ruleRef("varchar-length", "rows.2")],
    };
  const extended = byRow(8, "in-place", `${sizes}長さを表すバイト数は変わらないので、定義の書き換えで済む`);
  return { ...extended, rules: [...extended.rules, ruleRef("varchar-length", "rows.3")] };
}

function judgeChange(table: Table, change: Change, changes: readonly Change[]): Judgment {
  switch (change.kind) {
    case "add column":
    case "drop column":
    case "rename column":
      return byRow(
        1,
        "instant",
        "この変更だけなら INSTANT でできる。テーブルの状態は、次に全体の方式を決めるときに見る",
      );
    case "add index":
      return byRow(2, "in-place");
    case "drop index":
      return byRow(3, "in-place");
    case "add primary key":
      if (has(changes, "drop primary key")) return byRow(4, "rebuild");
      return {
        error: "主キーは 2 つ持てない",
        note: "t には主キーがあるので、DROP PRIMARY KEY と同時に指定しなければエラーにする",
        rules: [ruleRef("add-primary-key")],
      };
    case "drop primary key": {
      if (!has(changes, "add primary key"))
        return {
          error: "主キーの無いテーブルにはできない",
          note: "ADD PRIMARY KEY を同時に指定していないので、エラーにする",
          rules: [ruleRef("drop-primary-key", "rows.1")],
        };
      const replaced = byRow(5, "rebuild", "ADD PRIMARY KEY を同時に指定したので、INPLACE (作り直す) でできる");
      return { ...replaced, rules: [...replaced.rules, ruleRef("drop-primary-key", "rows.2")] };
    }
    case "modify column":
      return judgeType(columnOf(table, change.column).type, change.type);
    case "add foreign key": {
      const checked = byRow(10, "copy", "既存の行の値が参照先にあるかを検査するので、COPY でしかできない");
      return { ...checked, rules: [...checked.rules, ruleRef("add-foreign-key")] };
    }
    case "drop foreign key":
      return byRow(11, "in-place");
  }
}

/** The case that keeps a statement of ADD COLUMN and DROP COLUMN from INSTANT, with why, or none. */
function fallbackOf(table: Table, { changes, algorithm }: Statement): { at: number; why: string } | undefined {
  const added = changes.flatMap((change) => (change.kind === "add column" ? [change.type] : []));
  const count = table.columns.length + added.length;
  const [now, more] = [maxRecord(table), added.reduce((sum, type) => sum + maxSize(type), 0)];
  if (algorithm === "INPLACE") return { at: 1, why: "ALGORITHM=INPLACE を指定した" };
  if (algorithm === undefined && table.rows.length === 0) return { at: 2, why: "テーブルが空である" };
  if (count > COLUMN_LIMIT)
    return { at: 3, why: `消したカラムを含むカラムの数が ${count} になり、上限の ${COLUMN_LIMIT} を超える` };
  if (table.rowVersion >= VERSION_LIMIT) return { at: 4, why: `行バージョンが、上限の ${VERSION_LIMIT} に達している` };
  if (now + more > ROW_LIMIT)
    return {
      at: 5,
      why: `今の行の最大の ${now} バイトに、足すカラムの ${more} バイトを加えると、上限の ${ROW_LIMIT} バイトを超える`,
    };
  return undefined;
}

function judgeColumns(table: Table, statement: Statement): Judgment {
  const fallback = fallbackOf(table, statement);
  if (fallback === undefined)
    return {
      method: "instant",
      note: "INSTANT にできない場合のどれにも当てはまらない",
      rules: [ruleRef("instant-fallback", "otherwise")],
    };
  const { at, why } = fallback;
  if (statement.algorithm === "INSTANT")
    return { error: "INSTANT ではできない", note: `${why}ので、エラーにする`, rules: [ruleRef("instant-error")] };
  return {
    method: "rebuild",
    note: `${why}ので、INSTANT にせず、テーブルを作り直す`,
    rules: [ruleRef("instant-fallback", `cases.${at}`)],
  };
}

function judgeRenames(table: Table, { changes, algorithm }: Statement): Judgment {
  const isReferenced = changes.some((one) => one.kind === "rename column" && one.column === table.referenced);
  const rules = isReferenced ? [ruleRef("rename-referenced-column")] : [];
  if (!isReferenced)
    return {
      method: "instant",
      note: `RENAME COLUMN だけなので、${algorithm === "INPLACE" ? "ALGORITHM=INPLACE を指定していても、" : ""}INSTANT で行う`,
      rules: algorithm === "INPLACE" ? [ruleRef("method-by-algorithm", "rows.2")] : [],
    };
  const why = `他のテーブルの外部キーが ${table.referenced} を参照しているので、INSTANT にできない`;
  if (algorithm === "INSTANT")
    return {
      error: "INSTANT ではできない",
      note: `${why}。ALGORITHM=INSTANT を指定しているので、エラーにする`,
      rules: [...rules, ruleRef("method-by-algorithm", "rows.1")],
    };
  return { method: "in-place", note: `${why}。INPLACE で行う`, rules };
}

/** Whether the change adds or drops a column. */
const changesCount = ({ kind }: Change): boolean => kind === "add column" || kind === "drop column";

/** Judges a statement with a change that INSTANT cannot do. */
function judgeMixed({ changes, verdicts, algorithm }: Statement): Judgment {
  const whole = ruleRef("instant-whole-statement");
  if (algorithm === "INSTANT")
    return {
      error: "INSTANT ではできない",
      note: "INSTANT でできない変更があるのに、ALGORITHM=INSTANT を指定しているので、エラーにする",
      rules: [whole, ruleRef("method-by-algorithm", "rows.1")],
    };
  if (verdicts.includes("copy")) {
    if (algorithm === "INPLACE")
      return {
        error: "INPLACE ではできない",
        note: "COPY でしかできない変更があるのに、ALGORITHM=INPLACE を指定しているので、エラーにする",
        rules: [ruleRef("method-by-algorithm", "rows.2")],
      };
    const note = "COPY でしかできない変更があるので、全体を COPY で行う";
    return { method: "copy", note, rules: [whole, ruleRef("whole-statement-method", "cases.1")] };
  }
  // Alone, a column that is added or dropped is judged INSTANT, but outside INSTANT it takes a rebuild
  if (verdicts.includes("rebuild") || changes.some(changesCount))
    return {
      method: "rebuild",
      note: "COPY でしかできない変更はなく、テーブルを作り直す変更があるので、全体を INPLACE (作り直す) で行う",
      rules: [whole, ruleRef("whole-statement-method", "cases.2")],
    };
  return {
    method: "in-place",
    note: "COPY でしかできない変更も、テーブルを作り直す変更もないので、INPLACE (作り直さない) で行う",
    rules: [whole, ruleRef("whole-statement-method", "otherwise")],
  };
}

function judgeWhole(table: Table, statement: Statement): Judgment {
  const { changes, verdicts, algorithm } = statement;
  const count = (kind: Change["kind"]): number => changes.filter((one) => one.kind === kind).length;
  const visible = currentColumns(table).length + count("add column") - count("drop column");
  if (visible > COLUMN_LIMIT)
    return {
      error: "カラムが多すぎる",
      note: `消したカラムを除いても、カラムの数が ${visible} になり、上限の ${COLUMN_LIMIT} を超えるので、どの方式でもエラーにする`,
      rules: [ruleRef("visible-column-limit")],
    };
  if (algorithm === "COPY")
    return {
      method: "copy",
      note: "ALGORITHM=COPY を指定したので、変更の種類によらず COPY で行う",
      rules: [ruleRef("method-by-algorithm", "rows.3")],
    };
  if (verdicts.some((method) => method !== "instant")) return judgeMixed(statement);
  return changes.some(changesCount) ? judgeColumns(table, statement) : judgeRenames(table, statement);
}

/** Fails a statement by COPY that renames a column of a foreign key, or the one that another table refers to. */
function failByForeignKey(trace: Trace): boolean {
  const { foreignKeys, referenced } = trace.server.table;
  for (const [at, change] of trace.statement.changes.entries()) {
    if (change.kind !== "rename column") continue;
    const { column } = change;
    const foreignKey = foreignKeys.find((one) => one.column === column);
    if (foreignKey === undefined && column !== referenced) continue;
    trace.setStatement({ error: "COPY では、このカラムの名前を変えられない", wrong: at });
    trace.show({
      text: `COPY でできない変更を見つける: ${changeText(change)}`,
      note: `${column} は、${foreignKey === undefined ? "他のテーブルの外部キーが参照するカラム" : `外部キー ${foreignKey.name} のカラム`}なので、エラーにする`,
      rules: [ruleRef("copy-foreign-key-column")],
      focus: { change: at, parts: ["method"] },
    });
    return true;
  }
  return false;
}

/** Judges each change and then the statement, and returns the way to carry it out, or none after an error. */
export function judge(trace: Trace): Method | undefined {
  const { changes, algorithm } = trace.statement;
  const { table } = trace.server;
  for (const [at, change] of changes.entries()) {
    const judged = judgeChange(table, change, changes);
    const isWrong = "error" in judged;
    // With ALGORITHM=COPY, the storage engine is not asked how it can do the changes
    if (algorithm === "COPY" && !isWrong) continue;
    trace.setStatement(
      isWrong ? { error: judged.error, wrong: at } : { verdicts: [...trace.statement.verdicts, judged.method] },
    );
    trace.show({
      text: `${isWrong ? "変更を調べる" : "どの方式でできるかを、サーバーに答える"}: ${changeText(change)}`,
      note: judged.note,
      rules: judged.rules,
      focus: { change: at },
    });
    if (isWrong) return undefined;
  }
  const { note, rules, ...whole } = judgeWhole(table, trace.statement);
  trace.setStatement(whole);
  trace.show({ text: "ALTER TABLE の全体の方式を決める", note, rules, focus: { parts: ["method"] } });
  const { method } = trace.statement;
  return method === "copy" && failByForeignKey(trace) ? undefined : method;
}
