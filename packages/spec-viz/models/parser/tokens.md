---
from:
  - 005_parser/sql_parser.md#担うこと
  - 005_parser/sql_parser.md#構成要素
  - 005_parser/reference/sql_parser_spec.md#ステートメントの終端
---

```yaml
band:
  unit: item
  rows:
    - name: トークン
      cells:
        - { name: SELECT, kind: keyword }
        - { name: name, kind: identifier }
        - { name: FROM, kind: keyword }
        - { name: users, kind: identifier }
        - { name: WHERE, kind: keyword }
        - { name: id, kind: identifier }
        - { name: "=", kind: symbol }
        - { name: "1", kind: literal }
  kinds:
    keyword: { name: キーワード }
    identifier: { name: 識別子 }
    literal: { name: リテラル }
    symbol: { name: 記号 }
  above:
    - "字句解析:"
```
