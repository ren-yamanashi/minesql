import { FORCE_LEVELS, isReadOnlyStartup, type StartupSetting } from "./figures/whole";
import "./controls.css";

type Props = { setting: StartupSetting; onChange: (setting: StartupSetting) => void };

/** The values of the startup, which change the whole picture. */
export function Controls({ setting, onChange }: Props) {
  const { forceLevel } = setting;
  return (
    <div className="recovery-setting">
      <div role="group" aria-label="リカバリを強制する段階">
        <span>リカバリを強制する段階</span>
        {FORCE_LEVELS.map((level) => (
          <button
            key={level}
            type="button"
            aria-pressed={level === forceLevel}
            onClick={() => onChange({ ...setting, forceLevel: level })}
          >
            {level}
          </button>
        ))}
      </div>
      <div role="group" aria-label="読み取り専用の起動">
        <span>読み取り専用の起動</span>
        {[false, true].map((isReadOnly) => (
          <button
            key={String(isReadOnly)}
            type="button"
            aria-pressed={isReadOnly === isReadOnlyStartup(setting)}
            disabled={forceLevel === 6}
            onClick={() => onChange({ ...setting, isReadOnly })}
          >
            {isReadOnly ? "有効" : "無効"}
          </button>
        ))}
      </div>
      <small>
        {forceLevel === 6
          ? "段階 6 では、読み取り専用の起動になる"
          : "全体の図に効く。どちらもサーバーの設定ファイルの値で、起動時だけ指定できる。既定は 0 と無効"}
      </small>
    </div>
  );
}
