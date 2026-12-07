---
from:
  - 007_acl/acl.md#アカウント管理ステートメントと GRANT / REVOKE の実行
---

```yaml
links:
  left:
    title: 「エラー」に着く分岐
    items:
      - ホストは % か → いいえ
      - CREATE USER で、同じアカウントの行が既にあるか → はい
      - ALTER USER / DROP USER で、対象のアカウントの行はあるか → いいえ
      - GRANT で、対象のアカウントの行はあるか → いいえ
      - REVOKE で、対象のアカウントの行はあるか → いいえ
  right:
    title: エラー
    items:
      - 1235 (`ER_NOT_SUPPORTED_YET`)
      - 1396 (`ER_CANNOT_USER`)
      - 1410 (`ER_CANT_CREATE_USER_WITH_GRANT`)
      - 1141 (`ER_NONEXISTING_GRANT`)
  lines:
    - left: ホストは % か → いいえ
      right: 1235 (`ER_NOT_SUPPORTED_YET`)
      label: MySQL はホストに名前やパターンを
    - { left: CREATE USER で、同じアカウントの行が既にあるか → はい, right: 1396 (`ER_CANNOT_USER`) }
    - { left: ALTER USER / DROP USER で、対象のアカウントの行はあるか → いいえ, right: 1396 (`ER_CANNOT_USER`) }
    - { left: GRANT で、対象のアカウントの行はあるか → いいえ, right: 1410 (`ER_CANT_CREATE_USER_WITH_GRANT`) }
    - { left: REVOKE で、対象のアカウントの行はあるか → いいえ, right: 1141 (`ER_NONEXISTING_GRANT`) }
```
