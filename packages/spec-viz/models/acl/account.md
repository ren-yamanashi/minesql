---
from:
  - 007_acl/acl.md#アカウント
  - 007_acl/acl.md#グローバル権限
---

```mermaid
classDiagram
    class アカウント {
        ホスト (主キー)
        名前 (主キー)
    }
    class 認証文字列
    class グローバル権限 {
        SELECT : Y / N
        INSERT : Y / N
        UPDATE : Y / N
        DELETE : Y / N
        CREATE : Y / N
        DROP : Y / N
        ALTER : Y / N
        INDEX : Y / N
        REFERENCES : Y / N
        CREATE USER : Y / N
        GRANT OPTION : Y / N
    }
    アカウント "1" *-- "1" 認証文字列 : 持つ
    アカウント "1" *-- "1" グローバル権限 : 持つ
```
