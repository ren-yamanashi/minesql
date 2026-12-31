import type { Figure, FigureBox, FigureLine, FigureText } from "../../redo-overview/figure";

export const FORCE_LEVELS = [0, 1, 2, 3, 4, 5, 6] as const;

/** The values of the configuration file that change what a startup does. */
export type StartupSetting = {
  forceLevel: (typeof FORCE_LEVELS)[number];
  isReadOnly: boolean;
};

export const DEFAULT_SETTING: StartupSetting = { forceLevel: 0, isReadOnly: false };

/** Whether the startup is read only, which the last level makes it whatever the other value is. */
export const isReadOnlyStartup = ({ forceLevel, isReadOnly }: StartupSetting): boolean =>
  isReadOnly || forceLevel === 6;

const HEIGHT = 56;
const STEP = 90;
const yOf = (at: number): number => 110 + at * STEP;
const middleOf = (at: number): number => yOf(at) + HEIGHT / 2;

const STAGE = { x: 350, width: 280, height: HEIGHT };
const READ = { x: 40, width: 220, height: HEIGHT };

const STAGES = [
  { name: "判定", opens: "judge" },
  { name: "ページの修復", opens: "repair" },
  { name: "redo ログの適用", opens: "apply" },
  { name: "トランザクションの復元とロールバック", opens: "transactions" },
  { name: "起動の終わり", opens: "finish" },
];

const reads: FigureBox[] = [
  { lines: ["チェックポイントの LSN", "フラッシュ LSN"] },
  { name: "ダブルライトファイル" },
  { name: "redo ログファイル" },
  { name: "undo ログ" },
  { name: "DDL ログ" },
].map((read, at) => ({ ...READ, y: yOf(at), kind: "outside", ...read }));

/** What the values make a startup leave out. */
function skipsOf(setting: StartupSetting) {
  const { forceLevel } = setting;
  const isReadOnly = isReadOnlyStartup(setting);
  // Without the need for a crash recovery there is nothing to repair or to apply, and with it the startup stops
  const stopsOnRecovery = isReadOnly && forceLevel < 6;
  return {
    stopsOnRecovery,
    apply: stopsOnRecovery || forceLevel === 6,
    flush: isReadOnly || forceLevel >= 1,
    restore: forceLevel >= 5,
    rollback: forceLevel >= 3,
    background: isReadOnly || forceLevel >= 2,
    ddlLog: forceLevel >= 1,
    checkpoint: isReadOnly,
  };
}

type Skips = ReturnType<typeof skipsOf>;

const linesAt = (x: number, y: number, step: number, lines: readonly string[]): FigureText[] =>
  lines.map((text, at) => ({ x, y: y + at * step, text }));

const headed = (x: number, title: string, lines: readonly string[]): FigureText[] =>
  lines.length === 0 ? [] : [{ x, y: 15, text: title, isStrong: true }, ...linesAt(x, 31, 16, lines)];

/** What the judgment leads to. */
function judgmentTexts({ forceLevel }: StartupSetting, { stopsOnRecovery, restore }: Skips): FigureText[] {
  const unneeded = [
    "要らなければ、ページの修復と redo ログの",
    restore ? "適用を行わない" : "適用を行わずに、トランザクションの復元へ進む",
  ];
  if (forceLevel === 6)
    return [
      { x: 500, y: 180, text: "クラッシュリカバリが要るときも、起動を止めない", isStrong: true },
      { x: 645, y: 132, text: "要らなければ、ページの修復を行わない" },
    ];
  return [
    stopsOnRecovery
      ? { x: 500, y: 180, text: "クラッシュリカバリが要れば、起動を止める", isStrong: true }
      : { x: 500, y: 187, text: "クラッシュリカバリが要る" },
    ...linesAt(645, 132, 20, unneeded),
  ];
}

/** What becomes of the transactions, below their step. */
function transactionLines({ restore, rollback, background }: Skips): string[] {
  if (restore) return ["未完了のトランザクションも", "コミット済みとして扱う"];
  if (rollback) return ["作り直すだけで、変更を戻さず、", "コミット済みのものの後始末もしない"];
  return background ? ["ディクショナリを変更していない", "トランザクションは戻さない"] : [];
}

/** What the end of the startup does, one by one. */
const finishTexts = ({ ddlLog, background, checkpoint }: Skips): FigureText[] =>
  [
    { text: "DDL ログを再生する", isSkipped: ddlLog },
    { text: "バックグラウンドでのロールバックを始める", isSkipped: background },
    { text: "パージを始める", isSkipped: background },
    { text: "バッファプールの読み戻しを始める", isSkipped: background },
    { text: "定期的なチェックポイントを書く", isSkipped: checkpoint },
  ].map((line, at) => ({ x: 645, y: 482 + at * 17, ...line }));

/** The operations that end in an error. */
function errorLines(setting: StartupSetting): string[] {
  const { forceLevel } = setting;
  return [
    isReadOnlyStartup(setting) ? "テーブルへの書き込み" : "テーブルの行の挿入、更新、削除",
    ...(forceLevel >= 1 ? ["ALTER TABLE、テーブルの名前の変更"] : []),
    ...(forceLevel >= 4 ? ["テーブルとスキーマの作成と削除、ANALYZE TABLE"] : []),
  ];
}

/** What the levels change in no step of the picture. */
const otherLines = ({ forceLevel }: StartupSetting): string[] => [
  ...(forceLevel >= 1
    ? ["破損したページを見つけてもサーバーを動かし続ける", "サーバーが起動時に行うディクショナリの更新を省く"]
    : []),
  ...(forceLevel >= 2 ? ["マスタースレッドを動かさない"] : []),
];

/** What the picture says only when a value is not the default. */
function changedTexts(setting: StartupSetting, skips: Skips): FigureText[] {
  const goesOn = setting.forceLevel >= 1 && !skips.apply;
  return [
    ...headed(20, "図の処理のほかに変わること", otherLines(setting)),
    ...headed(645, "エラーになる操作", errorLines(setting)),
    ...linesAt(500, 360, 15, goesOn ? ["見つからないテーブルスペースが", "残っていても、起動を止めない"] : []),
    ...linesAt(500, 450, 15, transactionLines(skips)),
    ...finishTexts(skips),
    { x: 20, y: 555, text: "薄い箱と矢印、取り消し線の文: この設定では行わない処理" },
  ];
}

/** The steps of a startup from the top, between what each one reads on the left and what it repairs on the right. */
export function wholeOf(setting: StartupSetting): Figure {
  const skips = skipsOf(setting);
  const isDefault = setting.forceLevel === 0 && !setting.isReadOnly;
  const isStageSkipped = [false, skips.stopsOnRecovery, skips.apply, skips.restore, false];
  // The copies and the LSNs are read at every startup
  const isReadSkipped = [false, false, skips.apply, skips.restore, skips.ddlLog];
  const isRepairSkipped = [skips.stopsOnRecovery, skips.apply, skips.rollback];
  const flushesNot = skips.flush && !skips.apply;
  const stages: FigureBox[] = STAGES.map((stage, at) => ({
    ...STAGE,
    y: yOf(at),
    ...stage,
    isSkipped: isStageSkipped[at],
  }));
  const lines: FigureLine[] = [
    { path: `M415 54 V${yOf(0) - 3}` },
    { path: `M565 54 V${yOf(0) - 3}` },
    ...isReadSkipped.map((isSkipped, at) => ({ path: `M260 ${middleOf(at)} H347`, isSkipped })),
    ...isStageSkipped.slice(1).map((isSkipped, at) => ({
      path: `M490 ${yOf(at) + HEIGHT} V${yOf(at + 1) - 3}`,
      isSkipped,
    })),
    ...isRepairSkipped.map((isSkipped, at) => ({ path: `M630 ${middleOf(at + 1)} H767`, isSkipped })),
  ];
  return {
    label: "起動の手順と、それぞれがディスクから読むもの、直すもの",
    boxes: [
      { x: 350, y: 10, width: 130, height: 44, name: "正常終了", opens: "shutdown" },
      { x: 500, y: 10, width: 130, height: 44, name: "クラッシュ", kind: "outside" },
      { x: 20, y: 80, width: 260, height: 460, name: "ディスク", kind: "area" },
      ...reads,
      ...stages,
      { x: 750, y: 184, width: 230, height: 268, name: "ディスク", kind: "area" },
      { x: 770, y: 216, width: 190, height: 220, name: "データファイル", kind: "outside" },
    ],
    lines,
    texts: [
      { x: 577, y: 86, text: "サーバーがストレージエンジンを起動する" },
      ...judgmentTexts(setting, skips),
      ...["比べる", "読む", "読む", "読む", "読む"].map((text, at) => ({
        x: 315,
        y: middleOf(at) - 7,
        text,
        anchor: "middle" as const,
        isSkipped: isReadSkipped[at],
      })),
      ...["コピーで直す", flushesNot ? "適用する" : "適用して書き出す", "変更を戻す"].map((text, at) => ({
        x: 690,
        y: middleOf(at + 1) - 7,
        text,
        anchor: "middle" as const,
        isSkipped: isRepairSkipped[at],
      })),
      ...(flushesNot
        ? [{ x: 690, y: middleOf(2) + 18, text: "適用後に書き出す", anchor: "middle" as const, isSkipped: true }]
        : []),
      ...(isDefault
        ? linesAt(645, 494, 20, ["バックグラウンドでのロールバックと", "パージを始める"])
        : changedTexts(setting, skips)),
    ],
  };
}
