---
from:
  - 010_executor/executor.md#UPDATE と DELETE
---

```json
{
  "draw": "boxes",
  "boxes": {
    "empty": "まだ控えていない",
    "added": "控えた"
  },
  "scenarios": [
    {
      "name": "`a` が 1 の行で `SET a = a + 1, b = a`",
      "point": "後の代入の式は、前の代入で書き換えたカラムの値を読む",
      "start": {
        "rows": [
          {
            "name": "行バッファ",
            "boxes": [
              { "name": "`a`: 1", "id": "a" },
              { "name": "`b`", "id": "b" }
            ]
          },
          { "name": "変更前の行", "boxes": [] }
        ]
      },
      "steps": [
        {
          "action": "読んだ行を変更前の行として、別の行バッファに控える",
          "state": {
            "rows": [
              {
                "name": "行バッファ",
                "boxes": [
                  { "name": "`a`: 1", "id": "a" },
                  { "name": "`b`", "id": "b" }
                ]
              },
              {
                "name": "変更前の行",
                "boxes": [
                  { "name": "`a`: 1", "id": "old-a" },
                  { "name": "`b`", "id": "old-b" }
                ]
              }
            ]
          }
        },
        {
          "action": "`a = a + 1` を評価して `a` に書く",
          "state": {
            "rows": [
              {
                "name": "行バッファ",
                "boxes": [
                  { "name": "`a`: 2", "id": "a" },
                  { "name": "`b`", "id": "b" }
                ]
              },
              {
                "name": "変更前の行",
                "boxes": [
                  { "name": "`a`: 1", "id": "old-a" },
                  { "name": "`b`", "id": "old-b" }
                ]
              }
            ]
          }
        },
        {
          "action": "`b = a` を評価して `b` に書く",
          "result": "`a` は 2、`b` は 2",
          "state": {
            "rows": [
              {
                "name": "行バッファ",
                "boxes": [
                  { "name": "`a`: 2", "id": "a" },
                  { "name": "`b`: 2", "id": "b" }
                ]
              },
              {
                "name": "変更前の行",
                "boxes": [
                  { "name": "`a`: 1", "id": "old-a" },
                  { "name": "`b`", "id": "old-b" }
                ]
              }
            ]
          }
        }
      ]
    }
  ]
}
```
