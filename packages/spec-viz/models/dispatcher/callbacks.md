---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#内部セッションでの実行
drawing: tree
---

```mermaid
flowchart TD
    meta["メタデータ"] --> m1["リザルトセットの開始"]
    meta --> m2["カラムごとの定義"]
    meta --> m3["メタデータの終了"]
    data["データ"] --> d1["行の開始と終了"]
    data --> d2["値の型ごとの受け渡し (NULL、整数、小数、浮動小数点、日付時刻、文字列)"]
    status["ステータス"] --> s1["完了 (Affected Rows、Last Insert ID、警告数、サーバーの状態フラグ、メッセージ)"]
    status --> s2["エラー"]
    status --> s3["シャットダウン"]
    status --> alive["接続の生存確認"]
```
