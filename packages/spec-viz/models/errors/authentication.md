---
from:
  - errors/errors.md#認証
drawing: tree
---

```mermaid
flowchart TD
    f1045["1045: `Access denied for user '%-.48s'@'%-.64s' (using password: %s)`"] -- "1 つ目の `%s`" --> user["資格情報のユーザー名"]
    f1045 -- "2 つ目の `%s`" --> host["接続元のホスト (ホスト名が分かればホスト名、分からなければ IP アドレス)"]
    f1045 -- "3 つ目の `%s`" --> password["資格情報のパスワードが空でなければ `YES`、空なら `NO`"]
    f1045 -- "例" --> ex[" `Access denied for user 'alice'@'192.168.0.5' (using password: YES)`"]
```
