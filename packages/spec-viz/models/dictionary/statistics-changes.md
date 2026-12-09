---
from:
  - 006_dictionary/data_dictionary.md#ディクショナリテーブル
at: 保存と読み込みと削除
---

| 操作                                  | `column_statistics` の行           | `column_statistics_buckets` の行 |
| ------------------------------------- | ---------------------------------- | -------------------------------- |
| `ANALYZE TABLE` の `UPDATE HISTOGRAM` | 足すか書き換える                   | 古い行を消して新しい行を足す     |
| `ANALYZE TABLE` の `DROP HISTOGRAM`   | 消す                               | その id を持つ行をすべて消す     |
| `DROP TABLE`                          | そのテーブルのカラムの統計を消す   | その id を持つ行をすべて消す     |
| `ALTER TABLE`                         | 一部のカラムのカラムの統計を消す   | その id を持つ行をすべて消す     |
| `RENAME TABLE`                        | スキーマ名とテーブル名を書き換える | 変えない                         |
