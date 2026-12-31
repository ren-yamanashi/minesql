import { describe, expect, it } from "vite-plus/test";
import { DEFAULT_SETTING, FORCE_LEVELS, type StartupSetting, wholeOf } from "./whole";

type Level = StartupSetting["forceLevel"];

const everySetting = FORCE_LEVELS.flatMap((forceLevel) =>
  [false, true].map((isReadOnly): StartupSetting => ({ forceLevel, isReadOnly })),
);

const skippedOf = (setting: StartupSetting): string[] => {
  const { boxes, texts } = wholeOf(setting);
  return [
    ...boxes.filter(({ isSkipped }) => isSkipped).map(({ name }) => `箱 ${name}`),
    ...texts.filter(({ isSkipped }) => isSkipped).map(({ text }) => text),
  ];
};

const saidOf = (setting: StartupSetting): string =>
  wholeOf(setting)
    .texts.map(({ text }) => text)
    .join("\n");

/** What each level adds to the levels below it, from the rules force-level-effects and force-level-limits. */
const SKIPPED_FROM: Record<Level, string[]> = {
  0: [],
  1: ["DDL ログを再生する"],
  2: ["バックグラウンドでのロールバックを始める", "パージを始める", "バッファプールの読み戻しを始める"],
  3: ["変更を戻す"],
  4: [],
  5: ["箱 トランザクションの復元とロールバック"],
  6: ["箱 redo ログの適用", "定期的なチェックポイントを書く"],
};

/** From the rules rollback-rest-background, purge-start, buffer-restore-after-ddl and read-only-no-purge. */
const SKIPPED_BY_READ_ONLY = [
  "バックグラウンドでのロールバックを始める",
  "パージを始める",
  "バッファプールの読み戻しを始める",
  "定期的なチェックポイントを書く",
];

/** Both steps are only for a crash recovery, for which a read-only startup below the level 6 stops. */
const SKIPPED_BY_STOP = ["箱 ページの修復", "箱 redo ログの適用"];

const WATCHED = [...new Set([...Object.values(SKIPPED_FROM).flat(), ...SKIPPED_BY_READ_ONLY, ...SKIPPED_BY_STOP])];

describe("wholeOf", () => {
  it("既定の値では、何も省かず、値で変わることを書かない", () => {
    // WHEN
    const figure = wholeOf(DEFAULT_SETTING);

    // THEN
    expect([...figure.boxes, ...figure.lines, ...figure.texts].filter(({ isSkipped }) => isSkipped)).toEqual([]);
    expect(saidOf(DEFAULT_SETTING)).not.toMatch(/エラー|止め|省く|取り消し線/);
  });

  it.each(everySetting)("段階 $forceLevel、読み取り専用 $isReadOnly で、規則が省く処理だけを省く", (setting) => {
    // GIVEN
    const { forceLevel, isReadOnly } = setting;
    const expected = new Set([
      ...FORCE_LEVELS.filter((level) => level <= forceLevel).flatMap((level) => SKIPPED_FROM[level]),
      ...(isReadOnly ? SKIPPED_BY_READ_ONLY : []),
      ...(isReadOnly && forceLevel < 6 ? SKIPPED_BY_STOP : []),
    ]);

    // WHEN
    const skipped = skippedOf(setting).filter((name) => WATCHED.includes(name));

    // THEN
    expect(skipped.toSorted()).toEqual([...expected].toSorted());
  });

  it.each(everySetting)("段階 $forceLevel、読み取り専用 $isReadOnly で、エラーになる操作を書く", (setting) => {
    // GIVEN
    const { forceLevel, isReadOnly } = setting;
    const expected = {
      行の挿入: forceLevel >= 1,
      "ALTER TABLE": forceLevel >= 1,
      テーブルの名前の変更: forceLevel >= 1,
      テーブルとスキーマの作成と削除: forceLevel >= 4,
      "ANALYZE TABLE": forceLevel >= 4,
      テーブルへの書き込み: isReadOnly || forceLevel === 6,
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
    expect(said.includes("要るときも、起動を止めない")).toBe(forceLevel === 6);
    // The redo log is applied to its end only then
    expect(said.includes("見つからないテーブルスペースが")).toBe(forceLevel >= 1 && forceLevel < 6 && !isReadOnly);
  });

  it.each([
    { forceLevel: 0, isReadOnly: false, isFlushed: true },
    { forceLevel: 1, isReadOnly: false, isFlushed: false },
    { forceLevel: 5, isReadOnly: false, isFlushed: false },
  ] as const)("段階 $forceLevel で、適用の後にすべて書き出すかは $isFlushed", ({ isFlushed, ...setting }) => {
    // WHEN
    const skipped = skippedOf(setting);

    // THEN
    expect(skipped.includes("すべて書き出す")).toBe(!isFlushed);
  });
});
