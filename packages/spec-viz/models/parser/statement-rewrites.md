---
from:
  - 005_parser/sql_parser.md#ステートメントのノード
---

```yaml
links:
  left:
    title: 書いたステートメント
    items:
      - "`CREATE INDEX`"
      - "`DROP INDEX`"
      - ホストを省いたアカウント
      - "`LIMIT a, b`"
      - "`LIMIT b OFFSET a`"
  right:
    title: 作るノード
    items:
      - インデックスの追加の変更を 1 つ持つ `ALTER TABLE`
      - インデックスの削除の変更を 1 つ持つ `ALTER TABLE`
      - ホスト `%` のアカウント
      - 行数 b と飛ばす行数 a
  lines:
    - left: "`CREATE INDEX`"
      right: インデックスの追加の変更を 1 つ持つ `ALTER TABLE`
      label: "`CREATE INDEX` は"
    - left: "`DROP INDEX`"
      right: インデックスの削除の変更を 1 つ持つ `ALTER TABLE`
    - left: ホストを省いたアカウント
      right: ホスト `%` のアカウント
      label: アカウントのホストを省いたときは
    - left: "`LIMIT a, b`"
      right: 行数 b と飛ばす行数 a
    - left: "`LIMIT b OFFSET a`"
      right: 行数 b と飛ばす行数 a
```
