---
from:
  - 002_connection/authentication.md#認証ハンドラ (Authentication)
  - 002_connection/authentication.md#処理の流れ
---

| メカニズム      | やり取りの型           | TLS なしの TCP | TLS    | Unix ソケット |
| --------------- | ---------------------- | -------------- | ------ | ------------- |
| `MYSQL41`       | チャレンジレスポンス型 | 使える         | 使える | 使える        |
| `SHA256_MEMORY` | チャレンジレスポンス型 | 使える         | 使える | 使える        |
| `PLAIN`         | 1 往復型               | 使えない       | 使える | 使える        |
