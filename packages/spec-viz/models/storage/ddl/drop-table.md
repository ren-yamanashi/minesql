---
from:
  - 011_storage/009_ddl/ddl.md#テーブルの削除
  - 011_storage/009_ddl/ddl.md#DDL ログ
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    A["テーブルの動的メタデータの控えの削除と、<br/>ファイルの削除を、コミットしたら行う操作として記録する"] --> G{"DDL が<br/>コミットしたか"}
    G -- "はい" --> C["再生でファイルを消し、<br/>控えからテーブルの行を消す"]
    G -- "いいえ" --> R["記録は挿入ごと戻り、再生するものはない"]
```
