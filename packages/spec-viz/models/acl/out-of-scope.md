---
from:
  - 007_acl/acl.md#担わないこと
drawing: tree
---

```mermaid
flowchart TD
    grant["スキーマ単位・テーブル単位・<br/>カラム単位の権限"]
    role["ロール"]
    dynamic["動的権限"]
    proxy["プロキシユーザー"]
    settings["アカウントごとの設定"] --> password["パスワードの期限とポリシー、<br/>アカウントのロック"]
    settings --> tls["接続に TLS や証明書を必須にする指定<br/>(`REQUIRE SSL` など)"]
    settings --> limits["資源制限 (1 時間あたりのクエリ数・<br/>更新数・接続数と、同時接続数の上限)"]
    cache["ACL キャッシュ (アカウントと権限を<br/>メモリに読み込んだもの)"]
```
