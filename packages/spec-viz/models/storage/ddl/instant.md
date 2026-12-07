---
from:
  - 011_storage/009_ddl/ddl.md#INSTANT
---

```json
{
  "draw": "boxes",
  "boxes": {
    "added": "加わった"
  },
  "scenarios": [
    {
      "name": "`ADD COLUMN c` (既定値 0) を INSTANT で行う",
      "point": "行を書き換えず、追加より前のバージョンのレコードを読むときは、定義に控えた既定値をそのカラムの値にする",
      "start": {
        "values": { "テーブルの行バージョン": "0" },
        "rows": [
          { "name": "定義のカラム", "boxes": [{ "name": "a" }, { "name": "b" }] },
          {
            "name": "レコード",
            "boxes": [
              { "name": "r1", "tags": ["a = 1、b = 2", "バージョン 0"] },
              { "name": "r2", "tags": ["a = 3、b = 4", "バージョン 0"] }
            ]
          }
        ]
      },
      "steps": [
        {
          "action": "`ADD COLUMN c` (既定値 0) を INSTANT で行う",
          "result": "定義を変え、行バージョンを 1 つ進める。レコードは書き換えない",
          "state": {
            "values": { "テーブルの行バージョン": "1" },
            "rows": [
              {
                "name": "定義のカラム",
                "boxes": [{ "name": "a" }, { "name": "b" }, { "name": "c", "tags": ["既定値 0 を控える"] }]
              },
              {
                "name": "レコード",
                "boxes": [
                  { "name": "r1", "tags": ["a = 1、b = 2", "バージョン 0"] },
                  { "name": "r2", "tags": ["a = 3、b = 4", "バージョン 0"] }
                ]
              }
            ]
          }
        },
        {
          "action": "r1 を読む",
          "result": "r1 は追加より前のバージョンなので、c は控えた既定値 0 になる (a = 1、b = 2、c = 0)",
          "state": {
            "values": { "テーブルの行バージョン": "1" },
            "rows": [
              {
                "name": "定義のカラム",
                "boxes": [{ "name": "a" }, { "name": "b" }, { "name": "c", "tags": ["既定値 0 を控える"] }]
              },
              {
                "name": "レコード",
                "boxes": [
                  { "name": "r1", "tags": ["a = 1、b = 2", "バージョン 0"] },
                  { "name": "r2", "tags": ["a = 3、b = 4", "バージョン 0"] }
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
