---
from:
  - 007_acl/acl.md#アカウント
  - 007_acl/acl.md#グローバル権限
---

```yaml
links:
  left:
    title: MySQL
    items:
      - name: "`mysql.user` の行"
        items:
          - ホスト
          - 名前
          - 認証プラグイン名
          - 認証文字列
          - 権限ごとの Y / N のカラム (31 個)
          - name: アカウントごとの設定のカラム
            detail: パスワードの期限、ロック、TLS や証明書の必須の指定、資源制限
      - スキーマ単位・テーブル単位・カラム単位の権限のテーブル
  right:
    title: MineSQL
    items:
      - name: "`minesql.user` の行"
        items:
          - ホスト
          - 名前
          - 認証文字列
          - グローバル権限のフラグ (11 個)
  lines:
    - left: ホスト
      right: ホスト
      label: ホストの値は `%` だけを認める
    - { left: 名前, right: 名前 }
    - { left: 認証文字列, right: 認証文字列 }
    - { left: 権限ごとの Y / N のカラム (31 個), right: グローバル権限のフラグ (11 個) }
```
