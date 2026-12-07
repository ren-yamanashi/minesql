---
from:
  - 011_storage/009_ddl/ddl.md#方式の判定
at: "`ADD COLUMN` / `DROP COLUMN` は、次のときに"
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    S["ADD COLUMN / DROP COLUMN"] --> A{"ALGORITHM=INPLACE<br/>を指定したか"}
    A -- "はい" --> IP["INPLACE でテーブルを作り直す"]
    A -- "いいえ" --> B{"方式の指定がないか"}
    B -- "はい" --> E{"テーブルが空か"}
    E -- "はい" --> IP
    E -- "いいえ" --> C1{"カラムの数が<br/>上限を超えるか"}
    B -- "いいえ" --> C1
    C1 -- "はい" --> R{"ALGORITHM=INSTANT<br/>を指定したか"}
    C1 -- "いいえ" --> C2{"行バージョンが<br/>上限に達しているか"}
    C2 -- "はい" --> R
    C2 -- "いいえ" --> C3{"行の最大の大きさが<br/>上限を超えうるか"}
    C3 -- "はい" --> R
    C3 -- "いいえ" --> IN["INSTANT"]
    R -- "はい" --> ER["エラー"]
    R -- "いいえ" --> IP
```
