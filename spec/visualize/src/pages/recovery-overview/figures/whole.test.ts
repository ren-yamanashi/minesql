import { describe, expect, it } from "vite-plus/test";
import type { Figure } from "../../redo-overview/figure";
import { DEFAULT_SETTING, FORCE_LEVELS, type StartupSetting, wholeOf } from "./whole";

type Level = StartupSetting["forceLevel"];

const everySetting = FORCE_LEVELS.flatMap((forceLevel) =>
  [false, true].map((isReadOnly): StartupSetting => ({ forceLevel, isReadOnly })),
);

type Point = { x: number; y: number };

/** The name of the box at whose edge an arrow starts or ends, which leaves room for its head. */
function boxAt({ boxes }: Figure, { x, y }: Point): string {
  const box = boxes.find(
    (one) =>
      one.kind !== "area" &&
      x >= one.x - 4 &&
      x <= one.x + one.width + 4 &&
      y >= one.y - 4 &&
      y <= one.y + one.height + 4,
  );
  return box?.name ?? box?.lines?.[0] ?? "無い";
}

/** The arrows with the names of the boxes at their ends. */
const arrowsOf = (figure: Figure) =>
  figure.lines.map(({ path, isSkipped }) => {
    const [, x, y, command, end] = /^M(\d+) (\d+) ([HV])(\d+)$/.exec(path) ?? [];
    const from = { x: Number(x), y: Number(y) };
    const to = command === "H" ? { ...from, x: Number(end) } : { ...from, y: Number(end) };
    const name = `${boxAt(figure, from)} → ${boxAt(figure, to)}`;
    return { name, isSkipped, from, to };
  });

/** Everything drawn as left out: the boxes, the arrows, the words on an arrow with the arrow, and the other texts. */
function skippedOf(setting: StartupSetting): string[] {
  const figure = wholeOf(setting);
  const arrows = arrowsOf(figure);
  return [
    ...figure.boxes.filter(({ isSkipped }) => isSkipped).map(({ name }) => `箱 ${name}`),
    ...arrows.filter(({ isSkipped }) => isSkipped).map(({ name }) => name),
    ...figure.texts
      .filter(({ isSkipped }) => isSkipped)
      .map(({ x, y, text }) => {
        // The words of an arrow are right above it
        const arrow = arrows.find(
          ({ from, to }) => from.y === to.y && x > from.x && x < to.x && from.y > y && from.y < y + 10,
        );
        return arrow === undefined ? text : `${text}: ${arrow.name}`;
      }),
  ];
}

const saidOf = (setting: StartupSetting): string =>
  wholeOf(setting)
    .texts.map(({ text }) => text)
    .join("\n");

const RESTORE = "トランザクションの復元とロールバック";

/** What each level adds to the levels below it, from the rules force-level-effects and force-level-limits. */
const SKIPPED_FROM: Record<Level, string[]> = {
  0: [],
  1: ["DDL ログ → 起動の終わり", "読む: DDL ログ → 起動の終わり", "DDL ログを再生する"],
  2: ["バックグラウンドでのロールバックを始める", "パージを始める", "バッファプールの読み戻しを始める"],
  3: [`${RESTORE} → データファイル`, `変更を戻す: ${RESTORE} → データファイル`],
  4: [],
  5: [`箱 ${RESTORE}`, `redo ログの適用 → ${RESTORE}`, `undo ログ → ${RESTORE}`, `読む: undo ログ → ${RESTORE}`],
  6: ["箱 判定", "チェックポイントの LSN → 判定", "比べる: チェックポイントの LSN → 判定"],
};

/** The replay of the DDL log, which the level 1 and a read-only startup leave out (the rule read-only-no-purge). */
const SKIPPED_DDL_LOG = SKIPPED_FROM[1];

const SKIPPED_WITH_APPLY = [
  "箱 redo ログの適用",
  "ページの修復 → redo ログの適用",
  "redo ログファイル → redo ログの適用",
  "読む: redo ログファイル → redo ログの適用",
  "redo ログの適用 → データファイル",
  "適用して書き出す: redo ログの適用 → データファイル",
];

/** The rest of what a crash recovery alone does. The copies are read at every startup (the rule load-copies). */
const SKIPPED_WITH_REPAIR = [
  "箱 ページの修復",
  "判定 → ページの修復",
  "ページの修復 → データファイル",
  "コピーで直す: ページの修復 → データファイル",
];

/** From the rules rollback-rest-background, purge-start, buffer-restore-after-ddl and read-only-no-purge. */
const SKIPPED_BY_READ_ONLY = [
  "バックグラウンドでのロールバックを始める",
  "パージを始める",
  "バッファプールの読み戻しを始める",
  "定期的なチェックポイントを書く",
];

/** The rule flush-after-apply, for a startup that applies the redo log. */
const SKIPPED_FLUSH = ["適用後に書き出す"];

describe("wholeOf", () => {
  it("既定の値では、何も省かず、値で変わることを書かない", () => {
    // WHEN
    const skipped = skippedOf(DEFAULT_SETTING);

    // THEN
    expect(skipped).toEqual([]);
    expect(saidOf(DEFAULT_SETTING)).not.toMatch(/エラー|止め|省く|取り消し線/);
  });

  it("どの矢印も、両端に箱がある", () => {
    // WHEN
    const names = arrowsOf(wholeOf(DEFAULT_SETTING)).map(({ name }) => name);

    // THEN
    expect(names.filter((name) => name.includes("無い"))).toEqual([]);
    expect(new Set(names).size).toBe(names.length);
  });

  it.each(everySetting)("段階 $forceLevel、読み取り専用 $isReadOnly で、規則が省く処理だけを省く", (setting) => {
    // GIVEN
    const { forceLevel, isReadOnly } = setting;
    const stops = isReadOnly && forceLevel < 6;
    const expected = new Set([
      ...FORCE_LEVELS.filter((level) => level <= forceLevel).flatMap((level) => SKIPPED_FROM[level]),
      ...(isReadOnly || forceLevel === 6 ? [...SKIPPED_BY_READ_ONLY, ...SKIPPED_DDL_LOG] : []),
      ...(stops || forceLevel === 6 ? SKIPPED_WITH_REPAIR : []),
      ...(stops || forceLevel === 6 ? SKIPPED_WITH_APPLY : []),
      ...(!isReadOnly && forceLevel >= 1 && forceLevel <= 5 ? SKIPPED_FLUSH : []),
    ]);

    // WHEN
    const skipped = skippedOf(setting);

    // THEN
    expect(skipped.toSorted()).toEqual([...expected].toSorted());
  });

  it.each(everySetting)("段階 $forceLevel、読み取り専用 $isReadOnly で、段階ごとの処理を書く", (setting) => {
    // GIVEN
    const { forceLevel, isReadOnly } = setting;
    const expected = {
      破損したページを見つけてもサーバーを動かし続ける: forceLevel >= 1,
      サーバーが起動時に行うディクショナリの更新を省く: forceLevel >= 1,
      マスタースレッドを動かさない: forceLevel >= 2,
      // The level 3 leaves out the rollback of the others as well, and the level 5 takes all as committed
      "ディクショナリを変更していない\nトランザクションは戻さない": forceLevel === 2 || (isReadOnly && forceLevel < 3),
      "変更を戻さず、\nコミット済みのものの後始末もしない": forceLevel === 3 || forceLevel === 4,
      "未完了のトランザクションも\nコミット済みとして扱う": forceLevel >= 5,
    };

    // WHEN
    const said = saidOf(setting);

    // THEN
    expect(Object.fromEntries(Object.keys(expected).map((text) => [text, said.includes(text)]))).toEqual(expected);
  });

  it.each(everySetting)("段階 $forceLevel、読み取り専用 $isReadOnly で、エラーになる操作を書く", (setting) => {
    // GIVEN
    const { forceLevel } = setting;
    const isReadOnly = setting.isReadOnly || forceLevel === 6;
    const expected = {
      // A write to a table is every change of its rows
      テーブルへの書き込み: isReadOnly,
      "テーブルの行の挿入、更新、削除": forceLevel >= 1 && !isReadOnly,
      "ALTER TABLE": forceLevel >= 1,
      テーブルの名前の変更: forceLevel >= 1,
      テーブルとスキーマの作成と削除: forceLevel >= 4,
      "ANALYZE TABLE": forceLevel >= 4,
    };

    // WHEN
    const said = saidOf(setting);

    // THEN
    expect(Object.fromEntries(Object.keys(expected).map((name) => [name, said.includes(name)]))).toEqual(expected);
  });

  it.each(everySetting)("段階 $forceLevel、読み取り専用 $isReadOnly で、起動を止める場合を書く", (setting) => {
    // GIVEN
    const { forceLevel, isReadOnly } = setting;

    // WHEN
    const said = saidOf(setting);

    // THEN
    expect(said.includes("要れば、起動を止める")).toBe(isReadOnly && forceLevel < 6);
    expect(said.includes("クラッシュの後でも、起動を止めない")).toBe(forceLevel === 6);
    // The redo log is applied to its end only then
    expect(said.includes("見つからないテーブルスペースが")).toBe(forceLevel >= 1 && forceLevel < 6 && !isReadOnly);
  });

  it.each(everySetting)("段階 $forceLevel、読み取り専用 $isReadOnly で、修復が要らない場合を書く", (setting) => {
    // WHEN
    const said = saidOf(setting);

    // THEN
    // The level 6 does not judge whether a crash recovery is needed
    expect(said.includes("要らなければ、ページの修復と redo ログの\n適用を行わ")).toBe(setting.forceLevel < 6);
  });
});
