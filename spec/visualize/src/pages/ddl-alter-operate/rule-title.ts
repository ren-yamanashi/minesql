import { ruleTitle } from "../ddl-log-operate/rule-title";

/** Short names of the rules on ALTER TABLE that the model gives no name, having only their sentences. */
const TITLES: Record<string, string> = {
  "alter-method": "変更の種類ごとの方式",
  "varchar-length": "VARCHAR と VARBINARY の長さの変更",
  "instant-fallback": "ADD COLUMN / DROP COLUMN を INSTANT にしない場合",
  "instant-error": "ALGORITHM=INSTANT のエラー",
  "visible-column-limit": "カラムの数の上限",
  "rename-referenced-column": "参照されているカラムの RENAME COLUMN",
  "instant-whole-statement": "INSTANT にできる ALTER TABLE",
  "whole-statement-method": "INSTANT にできない ALTER TABLE の方式",
  "copy-foreign-key-column": "COPY での、外部キーのカラムの検査",
  "add-foreign-key": "ADD FOREIGN KEY の方式",
  "add-primary-key": "ADD PRIMARY KEY だけの指定",
  "drop-primary-key": "DROP PRIMARY KEY の方式",
  "instant-definition": "INSTANT で変えるもの",
  "bump-row-version": "行バージョンの進め方",
  "keep-default": "追加したカラムの既定値",
  "read-old-record": "古いレコードの読み方",
  "update-old-record": "古いレコードの更新",
  "rebuilt-row-version": "作り直した後の行バージョン",
  "commit-rebuild": "作り直したテーブルのコミットの段",
  "keep-scan-order": "主キーの順が変わらない作り直し",
  "set-copy-mark": "中間テーブルに印を付ける時点",
  "copy-insert": "印の付いた中間テーブルへの挿入",
  "clear-copy-mark": "中間テーブルの印を外す時点",
};

export const titleOf = (id: string): string => TITLES[id] ?? ruleTitle(id);
