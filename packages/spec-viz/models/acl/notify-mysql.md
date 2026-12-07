---
from:
  - 007_acl/acl.md#資格情報の変更の通知
---

```mermaid
sequenceDiagram
    participant X as サーバー本体 (アカウント管理ステートメントの実行)
    participant XP as X Plugin
    participant C as SHA256 パスワードキャッシュ
    X->>XP: アカウントの変更を知らせる (監査イベント)
    XP->>C: 該当のエントリを消す
```
