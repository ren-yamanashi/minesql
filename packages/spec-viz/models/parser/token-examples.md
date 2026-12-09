---
from:
  - 005_parser/reference/sql_parser_spec.md#字句規則
  - 005_parser/reference/sql_parser_spec.md#空白とコメント
  - 005_parser/reference/sql_parser_spec.md#識別子
  - 005_parser/reference/sql_parser_spec.md#リテラル
  - 005_parser/reference/sql_parser_spec.md#記号と演算子
---

```yaml
band:
  unit: item
  rows:
    - name: "`1abc`"
      cells:
        - { name: 1abc, kind: identifier }
    - name: "`1e5`"
      cells:
        - { name: "1e5", kind: literal, text: FLOAT_NUM }
    - name: "`0x1F`"
      cells:
        - { name: "0x1F", kind: literal, text: HEX_NUM }
    - name: "`0X1F`"
      cells:
        - { name: "0X1F", kind: identifier }
    - name: "`0x1g`"
      cells:
        - { name: "0x1g", kind: identifier }
    - name: "`t.key`"
      cells:
        - { name: t, kind: identifier }
        - { name: ., kind: symbol }
        - { name: key, kind: identifier }
    - name: "`'a' 'b'`"
      cells:
        - { name: "'a'", kind: literal }
        - { name: "'b'", kind: literal }
    - name: "`_binary'abc'`"
      cells:
        - { name: _binary, kind: charset, text: UNDERSCORE_CHARSET }
        - { name: "'abc'", kind: literal }
    - name: "`_latin1'abc'`"
      cells:
        - { name: _latin1, kind: identifier }
        - { name: "'abc'", kind: literal }
  kinds:
    identifier: { name: 識別子 }
    literal: { name: リテラル }
    symbol: { name: 記号 }
    charset: { name: 文字セットのイントロデューサー }
```
