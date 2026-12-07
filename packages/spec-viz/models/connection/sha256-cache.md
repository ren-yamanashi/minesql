---
from:
  - 002_connection/authentication.md#SHA256 パスワードキャッシュ (SHA256_password_cache)
  - 002_connection/authentication.md#アカウント照合ハンドラ (Account_verification_handler)
states:
  none: エントリなし
  cached: エントリあり
---

```mermaid
stateDiagram-v2
    [*] --> none: サーバーの起動 (キャッシュは空)
    none --> none: SHA256_MEMORY の認証 (失敗する)
    none --> cached: PLAIN の認証が成功
    cached --> cached: SHA256_MEMORY の認証 (エントリの値と比べる)
    cached --> cached: PLAIN の認証 (同じパスワードのエントリがあれば、認証文字列との照合を省いて成功にする)
    cached --> cached: PLAIN の認証が成功 (同じパスワードのエントリがなければ、値を置き換える)
    cached --> none: ALTER USER ... IDENTIFIED BY / DROP USER
```
