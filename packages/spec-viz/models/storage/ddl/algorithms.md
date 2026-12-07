---
from:
  - 011_storage/009_ddl/ddl.md#方式の判定
  - 011_storage/009_ddl/ddl.md#担うこと
  - 011_storage/009_ddl/ddl.md#MySQL の設計の要点
at: 変更の種類ごとの方式は次のとおり
---

| 変更                                    | MySQL の方式                                               | テーブルを作り直すか       | MineSQL の方式                 |
| --------------------------------------- | ---------------------------------------------------------- | -------------------------- | ------------------------------ |
| `ADD COLUMN` / `DROP COLUMN`            | INSTANT (例外は下の図)                                     | 行を書き換えない           | MySQL と同じ                   |
| `RENAME COLUMN`                         | INSTANT (他のテーブルの外部キーが参照するカラムは INPLACE) | 行を書き換えない           | MySQL と同じ                   |
| `ADD INDEX` / `ADD UNIQUE`              | INPLACE                                                    | 作り直さない               | MySQL と同じ                   |
| `DROP INDEX`                            | INPLACE                                                    | 作り直さない               | MySQL と同じ                   |
| `ADD PRIMARY KEY` / `DROP PRIMARY KEY`  | INPLACE                                                    | 作り直す                   | 主キーを消すだけの変更はエラー |
| `MODIFY COLUMN` による型の変更          | COPY                                                       | -                          | MySQL と同じ                   |
| `MODIFY COLUMN` で VARCHAR を伸ばすだけ | INPLACE (例外は下の図)                                     | 定義の長さだけを書き換える | MySQL と同じ                   |
| `ADD FOREIGN KEY`                       | 外部キーの検査が有効なら COPY (既存の行を検査する)         | -                          | 常に COPY                      |
| `DROP FOREIGN KEY`                      | INPLACE                                                    | 作り直さない               | MySQL と同じ                   |
