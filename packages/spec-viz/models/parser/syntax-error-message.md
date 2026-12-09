---
from:
  - 005_parser/reference/sql_parser_spec.md#構文エラー
  - 005_parser/sql_parser.md#構成要素
  - 005_parser/sql_parser.md#MineSQL の設計の要点
---

```yaml
band:
  unit: item
  rows:
    - name: 文言
      cells:
        - name: "`%s`"
          text: ER_SYNTAX_ERROR の文 (You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use)
        - name: " near '"
        - name: "`%-.80s`"
          text: エラー位置から入力の末尾までの文字列で、80 文字で切る
        - name: "' at line "
        - name: "`%d`"
          text: 行番号 (エラー位置より前にある改行の数に 1 を足したもの)
  above:
    - 形式は MySQL の
```
