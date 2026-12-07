---
from:
  - 005_parser/sql_parser.md#MySQL のパーサーの構成要素
---

```mermaid
sequenceDiagram
    participant P as 構文解析器
    participant L as 字句解析器
    participant R as parse tree のルートノード
    participant N as parse tree の子のノード
    participant C as SQL コマンド
    P->>L: 呼ぶ
    P->>R: parse tree を出力する
    R->>N: 子のノードのコンテキスト化をする
    N->>N: 与えられたコンテキスト (今どのクエリブロックの中か など) をもとに、自分に対応する AST のノードを作る
    N->>N: 下のノードへ再帰的に進んで AST を組み上げる
    R->>C: 出来上がった AST を持つ SQL コマンドを作る
```
