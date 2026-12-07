---
from:
  - 005_parser/reference/sql_parser_spec.md#キーワード
  - 005_parser/reference/sql_parser_spec.md#識別子
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    word["識別子と同じ規則で語を切り出す"] --> table{"キーワード表にあるか<br/>(大文字小文字を区別しない)"}
    table -- "いいえ" --> ident["識別子のトークンを返す"]
    table -- "はい" --> keyword["その語のトークンを返す"]
    keyword --> reserved{"ident_keyword に<br/>現れる語 (非予約語) か"}
    reserved -- "はい" --> both["識別子としても受理する"]
    reserved -- "いいえ (予約語)" --> quoted["引用しないと識別子に使えない"]
```
