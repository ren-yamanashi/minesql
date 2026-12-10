---
from:
  - 005_parser/sql_parser.md#エラー
  - 005_parser/sql_parser.md#担うこと
  - 005_parser/reference/sql_parser_spec.md#構文エラー
  - 005_parser/reference/sql_parser_spec.md#識別子
outside:
  prepare: prepare
  optimizer: optimizer
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 220}}}%%
    statement["ステートメント<br/>(文字列)"] --> grammar
    subgraph parser ["SQL パーサー"]
        grammar{"文法に合うか"} -- "いいえ" --> syntax["構文エラーを返す<br/>(文法に合わなくなった箇所の<br/>行番号とその箇所からの<br/>抜粋を含む)"]
    end
    syntax --> keep["セッションは<br/>継続する"]
    grammar -- "はい" --> name
    subgraph prepare ["プリペア"]
        name{"存在する<br/>テーブルや<br/>カラムを<br/>指しているか"} -- "いいえ" --> failure["プリペアの段階の<br/>エラーを返す<br/>(構文エラーにはしない)"]
    end
    name -- "はい" --> optimizer["オプティマイザ"]
```
