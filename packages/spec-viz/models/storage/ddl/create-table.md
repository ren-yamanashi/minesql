---
from:
  - 011_storage/009_ddl/ddl.md#テーブルの作成
  - 011_storage/009_ddl/ddl.md#DDL ログ
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    A["テーブルスペースのファイル、インデックスごとの B+Tree、<br/>テーブルの内部形式を作る"] --> B["ファイルの削除、B+Tree の解放、内部形式の破棄を、<br/>ロールバックしたら取り消す操作として記録する"]
    B --> G{"DDL が<br/>ロールバックしたか"}
    G -- "はい" --> R["残った記録の再生で、ファイルと B+Tree を消し、<br/>内部形式を破棄する"]
    G -- "いいえ" --> C["記録は消えていて、再生するものはない"]
```
