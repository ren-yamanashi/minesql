---
from:
  - 005_parser/sql_parser.md#AST のノード
  - 005_parser/sql_parser.md#MineSQL の設計の要点
---

```json
{
  "draw": "boxes",
  "boxes": {
    "empty": "まだない",
    "added": "作った"
  },
  "scenarios": [
    {
      "name": "MineSQL の構文解析器",
      "point": "子が揃ってから親を作る",
      "start": {
        "rows": [
          {
            "name": "親 (クエリブロック)",
            "boxes": []
          },
          {
            "name": "子 (項目、テーブル)",
            "boxes": []
          }
        ]
      },
      "steps": [
        {
          "action": "select list の項目を作る",
          "state": {
            "rows": [
              {
                "name": "親 (クエリブロック)",
                "boxes": []
              },
              {
                "name": "子 (項目、テーブル)",
                "boxes": [
                  {
                    "name": "select list の項目: name",
                    "id": "item"
                  }
                ]
              }
            ]
          }
        },
        {
          "action": "テーブル参照を作る",
          "state": {
            "rows": [
              {
                "name": "親 (クエリブロック)",
                "boxes": []
              },
              {
                "name": "子 (項目、テーブル)",
                "boxes": [
                  {
                    "name": "select list の項目: name",
                    "id": "item"
                  },
                  {
                    "name": "テーブル参照: users",
                    "id": "table"
                  }
                ]
              }
            ]
          }
        },
        {
          "action": "子の解析結果からクエリブロックを作る",
          "state": {
            "rows": [
              {
                "name": "親 (クエリブロック)",
                "boxes": [
                  {
                    "name": "クエリブロック",
                    "id": "block",
                    "tags": ["select list: name", "FROM: users"]
                  }
                ]
              },
              {
                "name": "子 (項目、テーブル)",
                "boxes": [
                  {
                    "name": "select list の項目: name",
                    "id": "item"
                  },
                  {
                    "name": "テーブル参照: users",
                    "id": "table"
                  }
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
