---
from:
  - 008_prepare/type_rules.md#0 での除算と ELSE のない CASE
at: "`/`、`DIV`、`%`、`MOD` の右辺が 0"
---

| ステートメント           | MySQL                                               | MineSQL                                          |
| ------------------------ | --------------------------------------------------- | ------------------------------------------------ |
| SELECT                   | 結果は NULL、警告 ER_DIVISION_BY_ZERO               | エラー ER_DIVISION_BY_ZERO (NULL を持たないため) |
| INSERT / UPDATE / DELETE | エラー (既定の厳格モードが警告をエラーに格上げする) | エラー ER_DIVISION_BY_ZERO (NULL を持たないため) |
