---
from:
  - 005_parser/sql_parser.md#MineSQL の設計の要点
at: ステートメントの種別の違いは
outside:
  session: session
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 220}}}%%
    statement["ステートメント<br/>全体"] --> rule{"どの文法規則に<br/>当てはまったか"}
    rule -- "SELECT の規則" --> select["SELECT の<br/>SQL コマンドを作る"]
    rule -- "CREATE TABLE の規則" --> create["CREATE TABLE の<br/>SQL コマンドを作る"]
    rule -- "ほかの種別の規則" --> other["その種別の<br/>SQL コマンドを作る"]
    subgraph session ["内部セッション"]
        prepare["プリペアする"] --> execute["実行する"]
    end
    select --> prepare
    create --> prepare
    other --> prepare
```
