---
from:
  - 005_parser/reference/sql_parser_spec.md#リテラル
---

```yaml
links:
  left:
    title: 書いた形
    items:
      - '`\0`'
      - '`\b`'
      - '`\n`'
      - '`\r`'
      - '`\t`'
      - '`\Z`'
      - '`\%`'
      - '`\_`'
      - '`\\`'
      - "`\\'`"
      - "`''`"
      - '`""`'
  right:
    title: 読み取った値
    items:
      - NUL
      - 後退
      - 改行
      - 復帰
      - タブ
      - Ctrl-Z
      - '`\%` (2 文字のまま)'
      - '`\_` (2 文字のまま)'
      - '`\`'
      - "`'`"
      - '`"`'
  lines:
    - { left: '`\0`', right: NUL }
    - { left: '`\b`', right: 後退 }
    - { left: '`\n`', right: 改行 }
    - { left: '`\r`', right: 復帰 }
    - { left: '`\t`', right: タブ }
    - { left: '`\Z`', right: Ctrl-Z }
    - { left: '`\%`', right: '`\%` (2 文字のまま)' }
    - { left: '`\_`', right: '`\_` (2 文字のまま)' }
    - { left: '`\\`', right: '`\`' }
    - { left: "`\\'`", right: "`'`" }
    - { left: "`''`", right: "`'`" }
    - { left: '`""`', right: '`"`' }
```
