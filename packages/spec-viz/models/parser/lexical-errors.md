---
from:
  - 005_parser/reference/sql_parser_spec.md#構文エラー
---

```yaml
links:
  left:
    title: 字句の誤り
    items:
      - 閉じていない文字列
      - 閉じていないバッククォート
      - 閉じていないコメント
  right:
    title: 構文解析器に渡るトークン
    items:
      - 引用符 1 文字のトークン
      - 受理不能なトークン (`ABORT_SYM`)
  lines:
    - { left: 閉じていない文字列, right: 引用符 1 文字のトークン }
    - { left: 閉じていないバッククォート, right: 受理不能なトークン (`ABORT_SYM`) }
    - { left: 閉じていないコメント, right: 受理不能なトークン (`ABORT_SYM`) }
```
