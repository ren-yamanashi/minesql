---
from:
  - 007_acl/acl.md#権限テーブルと ACL キャッシュ
  - 007_acl/acl.md#担わないこと
at: MineSQL は ACL キャッシュを持たないので
---

```mermaid
flowchart LR
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    St["アカウント管理ステートメントと<br/>GRANT / REVOKE"] -->|"更新する"| T[("minesql.user")]
    A["認証"] -->|"認証のたびに検索する"| T
```
