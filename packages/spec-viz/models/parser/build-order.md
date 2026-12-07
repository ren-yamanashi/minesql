---
from:
  - 005_parser/sql_parser.md#構文解析とコンテキスト化を分けた理由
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
      "name": "MySQL 5.6 の構文解析器",
      "point": "親 (クエリブロック) が子 (項目、テーブル) より先にでき、子を読むたびに親を書き換えていく",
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
          "action": "`SELECT` を読んだ直後のアクションで、クエリブロックを先に作り、「今は select list を読んでいる」という状態にする",
          "state": {
            "rows": [
              {
                "name": "親 (クエリブロック)",
                "boxes": [
                  {
                    "name": "クエリブロック",
                    "id": "block"
                  }
                ]
              },
              {
                "name": "子 (項目、テーブル)",
                "boxes": []
              }
            ]
          }
        },
        {
          "action": "`name` を読んだアクションが、そのクエリブロックに項目を足す",
          "state": {
            "rows": [
              {
                "name": "親 (クエリブロック)",
                "boxes": [
                  {
                    "name": "クエリブロック",
                    "id": "block",
                    "tags": ["select list に name を足す"]
                  }
                ]
              },
              {
                "name": "子 (項目、テーブル)",
                "boxes": [
                  {
                    "name": "項目: name",
                    "id": "item"
                  }
                ]
              }
            ]
          }
        },
        {
          "action": "`FROM users` を読み終えたアクションが、名前解決コンテキストのテーブル一覧を設定する",
          "state": {
            "rows": [
              {
                "name": "親 (クエリブロック)",
                "boxes": [
                  {
                    "name": "クエリブロック",
                    "id": "block",
                    "tags": ["select list に name を足す", "名前解決コンテキストのテーブル一覧を users にする"]
                  }
                ]
              },
              {
                "name": "子 (項目、テーブル)",
                "boxes": [
                  {
                    "name": "項目: name",
                    "id": "item"
                  },
                  {
                    "name": "テーブル: users",
                    "id": "table"
                  }
                ]
              }
            ]
          }
        }
      ]
    },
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
