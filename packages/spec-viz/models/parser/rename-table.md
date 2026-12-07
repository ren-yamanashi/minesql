---
from:
  - 005_parser/sql_parser.md#ステートメントのノード
  - 005_parser/reference/sql_parser_spec.md#RENAME TABLE
---

```json
{
  "draw": "boxes",
  "boxes": {},
  "scenarios": [
    {
      "name": "`RENAME TABLE a TO tmp, b TO a, tmp TO b`",
      "point": "`a` と `b` の名前を入れ替える",
      "start": {
        "rows": [
          {
            "name": "テーブル",
            "boxes": [
              { "name": "`a`", "id": "a", "tags": ["元の名前 `a`"] },
              { "name": "`b`", "id": "b", "tags": ["元の名前 `b`"] }
            ]
          }
        ]
      },
      "steps": [
        {
          "action": "`a TO tmp`",
          "state": {
            "rows": [
              {
                "name": "テーブル",
                "boxes": [
                  { "name": "`tmp`", "id": "a", "tags": ["元の名前 `a`"] },
                  { "name": "`b`", "id": "b", "tags": ["元の名前 `b`"] }
                ]
              }
            ]
          }
        },
        {
          "action": "`b TO a`",
          "state": {
            "rows": [
              {
                "name": "テーブル",
                "boxes": [
                  { "name": "`tmp`", "id": "a", "tags": ["元の名前 `a`"] },
                  { "name": "`a`", "id": "b", "tags": ["元の名前 `b`"] }
                ]
              }
            ]
          }
        },
        {
          "action": "`tmp TO b`",
          "state": {
            "rows": [
              {
                "name": "テーブル",
                "boxes": [
                  { "name": "`b`", "id": "a", "tags": ["元の名前 `a`"] },
                  { "name": "`a`", "id": "b", "tags": ["元の名前 `b`"] }
                ]
              }
            ]
          }
        },
        {
          "action": "最後に 1 度だけコミットする",
          "state": {
            "rows": [
              {
                "name": "テーブル",
                "boxes": [
                  { "name": "`b`", "id": "a", "tags": ["元の名前 `a`"] },
                  { "name": "`a`", "id": "b", "tags": ["元の名前 `b`"] }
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
