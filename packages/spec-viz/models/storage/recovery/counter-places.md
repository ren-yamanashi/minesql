---
from:
  - 011_storage/010_recovery/recovery.md#動的メタデータの控え
---

```yaml
links:
  left:
    title: AUTO_INCREMENT のカウンタを保つ場所
    items:
      - redo ログ
      - 控え (テーブルごとの行)
      - テーブルの定義のエンジン固有の情報
  right:
    title: 書く時と書く値
    items:
      - name: 挿入・更新で書いた値が、テーブルの保った最大値を超えたとき
        detail: その値を動的メタデータとして書く
      - name: チェックポイントのたび
        detail: 変わった動的メタデータを書く
      - name: クラッシュリカバリの最後
        detail: redo ログから集めた動的メタデータを書く
      - name: DDL のとき
        detail: その時点の値を書く
  lines:
    - { left: redo ログ, right: 挿入・更新で書いた値が、テーブルの保った最大値を超えたとき }
    - { left: 控え (テーブルごとの行), right: チェックポイントのたび }
    - { left: 控え (テーブルごとの行), right: クラッシュリカバリの最後 }
    - { left: テーブルの定義のエンジン固有の情報, right: DDL のとき }
```
