---
from:
  - 006_dictionary/data_dictionary.md#オブジェクトキャッシュ
---

```yaml
links:
  left:
    title: MySQL
    items:
      - name: スキーマの区画
        detail: "`schema_definition_cache` の既定値 256"
      - name: テーブルの区画
        detail: "`max_connections` の値 (既定 151)"
      - name: カラムの統計の区画
        detail: 32 で固定 (システム変数を持たない)
      - テーブルスペース、ストアドプログラム、文字セットと照合順序などの区画
  right:
    title: MineSQL
    items:
      - name: スキーマの区画
        detail: "設定ファイルの `schema_definition_cache` (既定は MySQL と同じ 256)"
      - テーブルの区画
      - name: カラムの統計の区画
        detail: MySQL と同じく 32 で固定
  lines:
    - left: スキーマの区画
      right: スキーマの区画
      label: MineSQL はシステム変数を持たないので
    - { left: テーブルの区画, right: テーブルの区画 }
    - { left: カラムの統計の区画, right: カラムの統計の区画 }
```
