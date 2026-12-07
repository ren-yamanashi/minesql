---
from:
  - 007_acl/acl.md#資格情報の変更の通知
at: MineSQL 特有の仕様
---

```mermaid
sequenceDiagram
    participant X as ALTER USER / DROP USER の実行
    participant C as SHA256 パスワードキャッシュ
    X->>C: 該当のエントリを直接消す
```
