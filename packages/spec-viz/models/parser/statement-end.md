---
from:
  - 005_parser/reference/sql_parser_spec.md#ステートメントの終端
  - 005_parser/reference/sql_parser_spec.md#構文エラー
  - 005_parser/reference/sql_parser_spec.md#ステートメントの入口
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    input["入力を受け取る"] --> first{"最初のトークンは<br/>終端のトークン (END_OF_INPUT) か"}
    first -- "はい" --> blank{"空白だけの入力か"}
    blank -- "はい" --> empty["ER_EMPTY_QUERY を返す<br/>(1065、42000、Query was empty)"]
    blank -- "いいえ (コメントだけ)" --> nothing["何もしないステートメントとして成功する"]
    first -- "いいえ" --> statement["1 つのステートメントを解析する"]
    statement --> next{"ステートメントの直後のトークン"}
    next -- "終端のトークン" --> accept["受理する"]
    next -- "; のトークン" --> after{"; の後ろは<br/>終端のトークンか"}
    after -- "はい" --> accept
    after -- "いいえ (別のステートメント)" --> error["構文エラーを返す"]
```
