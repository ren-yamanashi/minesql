---
from:
  - 005_parser/sql_parser.md#式のノード
at: NOT のノードを作るときは
---

```mermaid
flowchart TD
    start["NOT のノードを作る"] --> boolean{"子は<br/>真偽を返す式か"}
    boolean -- "いいえ" --> condition["子を<br/>0 #60;#62; 子 の比較にする"]
    boolean -- "はい" --> kind{"子のノードの<br/>種類"}
    condition --> kind
    kind -- "比較" --> compare["逆の比較にする<br/>(= と #60;#62;、<br/>#60; と #62;=、<br/>#62; と #60;= を<br/>入れ替える)"]
    kind -- "NOT" --> not["その子を<br/>そのまま返す"]
    kind -- "AND (OR)" --> and["各子に<br/>同じ規則で<br/>NOT を当て、<br/>OR (AND) にする"]
    kind -- "BETWEEN か IN" --> between["否定の印を<br/>反転する"]
    kind -- "真偽の判定" --> truth["判定の種類を<br/>反転する<br/>(IS TRUE と<br/>IS NOT TRUE、<br/>IS FALSE と<br/>IS NOT FALSE)"]
    kind -- "XOR" --> xor["一方の辺に<br/>同じ規則で<br/>NOT を当てる"]
    kind -- "それ以外<br/>(LIKE、真偽のリテラル)" --> other["NOT のノードを<br/>作る"]
```
