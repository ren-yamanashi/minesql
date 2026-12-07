---
from:
  - 007_acl/acl.md#権限テーブルと ACL キャッシュ
---

```mermaid
flowchart LR
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    St["アカウント管理ステートメントと<br/>GRANT / REVOKE"] -->|"テーブルを更新する"| T[("権限テーブル<br/>(mysql.user と、<br/>スキーマ単位以下のテーブル)")]
    St -->|"キャッシュを更新する"| K["ACL キャッシュ (メモリ上)"]
    T -->|"起動時に読み込む"| K
    D["テーブルの直接の変更"] -->|"変更する"| T
    F["FLUSH PRIVILEGES"] -->|"テーブルから読み直す"| K
```
