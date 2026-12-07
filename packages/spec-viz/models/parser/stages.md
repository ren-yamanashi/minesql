---
from:
  - 005_parser/sql_parser.md#MineSQL の設計の要点
  - 005_parser/sql_parser.md#MySQL のパーサーの処理の流れ
---

```yaml
links:
  left:
    title: MySQL
    items:
      - "字句解析: トークンに分解する"
      - "構文解析: 文法規則に従って parse tree を作る"
      - "コンテキスト化: parse tree を辿って AST (クエリブロックと式) を作る"
      - SQL コマンドを作る
  right:
    title: MineSQL
    items:
      - "字句解析: トークンに分解する"
      - "構文解析: 文法規則に従って AST を作る"
      - SQL コマンドを作る
  lines:
    - left: "字句解析: トークンに分解する"
      right: "字句解析: トークンに分解する"
    - left: "構文解析: 文法規則に従って parse tree を作る"
      right: "構文解析: 文法規則に従って AST を作る"
      label: 構文解析が AST を直接作り
    - left: SQL コマンドを作る
      right: SQL コマンドを作る
      label: パーサーは文字列から AST を持つ SQL コマンドまでを作り
```
