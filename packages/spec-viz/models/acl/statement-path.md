---
from:
  - 007_acl/acl.md#アカウント管理ステートメントの経路
  - 007_acl/acl.md#caching_sha2_password の認証文字列
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    O["権限テーブルを開く"] --> L["ACL キャッシュを排他する"]
    L --> V["属性を検証し、<br/>認証文字列を生成する"]
    V --> W["mysql.user の行を置き換える"]
    W --> K["キャッシュを更新する"]
    K --> N["ストレージエンジンと監査に通知する"]
    N --> C["コミットする"]
```
