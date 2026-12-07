---
from:
  - 006_dictionary/data_dictionary.md#定義をどこに持つかの変遷
---

```yaml
links:
  left:
    title: 5.7 まで
    items:
      - .frm ファイル (テーブルごと)
      - mysql スキーマのテーブル (非トランザクショナル)
      - InnoDB 独自のシステムテーブル
  right:
    title: "8.0"
    items:
      - ディクショナリテーブル (InnoDB のテーブル、ユーザーから隠す)
      - "`information_schema` のビュー (ユーザーに定義を見せる)"
      - 定義の写し (SDI) (テーブルのデータと同じテーブルスペースファイルに書く)
  lines:
    - left: .frm ファイル (テーブルごと)
      right: ディクショナリテーブル (InnoDB のテーブル、ユーザーから隠す)
    - left: mysql スキーマのテーブル (非トランザクショナル)
      right: ディクショナリテーブル (InnoDB のテーブル、ユーザーから隠す)
    - left: InnoDB 独自のシステムテーブル
      right: ディクショナリテーブル (InnoDB のテーブル、ユーザーから隠す)
```
