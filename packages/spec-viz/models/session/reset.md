---
from:
  - 004_session/internal_session.md#セッションのリセット
---

```json
{
  "draw": "boxes",
  "boxes": {
    "empty": "なし",
    "added": "入れた",
    "removed": "ロールバックで消えた"
  },
  "scenarios": [
    {
      "name": "`USE db1` → `BEGIN` → `INSERT` の後に `Session.Reset` (`keep_open = true`) を送る",
      "point": "`INSERT` で入れた行は消え、デフォルトスキーマは `db1` のまま残る",
      "start": {
        "rows": [{ "name": "INSERT で入れた行", "boxes": [] }],
        "values": { "デフォルトスキーマ": "", "トランザクションの状態": "なし" }
      },
      "steps": [
        {
          "action": "`USE db1`",
          "state": {
            "rows": [{ "name": "INSERT で入れた行", "boxes": [] }],
            "values": { "デフォルトスキーマ": "`db1`", "トランザクションの状態": "なし" }
          }
        },
        {
          "action": "`BEGIN`",
          "state": {
            "rows": [{ "name": "INSERT で入れた行", "boxes": [] }],
            "values": { "デフォルトスキーマ": "`db1`", "トランザクションの状態": "進行中" }
          }
        },
        {
          "action": "`INSERT`",
          "state": {
            "rows": [{ "name": "INSERT で入れた行", "boxes": [{ "name": "行" }] }],
            "values": { "デフォルトスキーマ": "`db1`", "トランザクションの状態": "進行中" }
          }
        },
        {
          "action": "`Session.Reset`\n(`keep_open = true`)",
          "state": {
            "rows": [{ "name": "INSERT で入れた行", "boxes": [] }],
            "values": { "デフォルトスキーマ": "`db1`", "トランザクションの状態": "なし" }
          }
        },
        {
          "action": "`SELECT * FROM t`",
          "result": "`db1.t` を読む",
          "state": {
            "rows": [{ "name": "INSERT で入れた行", "boxes": [] }],
            "values": { "デフォルトスキーマ": "`db1`", "トランザクションの状態": "なし" }
          }
        }
      ]
    }
  ]
}
```
