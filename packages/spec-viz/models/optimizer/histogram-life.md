---
from:
  - 009_optimizer/optimizer.md#ヒストグラム
---

```json
{
  "draw": "boxes",
  "boxes": {
    "empty": "ヒストグラムを持たない",
    "added": "作った",
    "removed": "消した"
  },
  "scenarios": [
    {
      "name": "`AUTO UPDATE` を付けて作る",
      "point": "テーブルの統計を計算し直すたびに、同じバケットの数で作り直す",
      "start": {
        "rows": [{ "name": "カラムのヒストグラム", "boxes": [] }]
      },
      "steps": [
        {
          "action": "`ANALYZE TABLE ... UPDATE HISTOGRAM` (`AUTO UPDATE` を付ける)",
          "result": "ヒストグラムを作る",
          "state": {
            "rows": [
              {
                "name": "カラムのヒストグラム",
                "boxes": [{ "name": "ヒストグラム", "id": "h", "tags": ["`AUTO UPDATE`"] }]
              }
            ]
          }
        },
        {
          "action": "`ANALYZE TABLE` (ヒストグラムの指定なし) でテーブルの統計を計算し直す",
          "result": "同じバケットの数で作り直す",
          "state": {
            "rows": [
              {
                "name": "カラムのヒストグラム",
                "boxes": [{ "name": "ヒストグラム", "id": "h", "tags": ["`AUTO UPDATE`"] }]
              }
            ]
          }
        },
        {
          "action": "ストレージエンジンが背景でテーブルの統計を計算し直す",
          "result": "同じバケットの数で作り直す",
          "state": {
            "rows": [
              {
                "name": "カラムのヒストグラム",
                "boxes": [{ "name": "ヒストグラム", "id": "h", "tags": ["`AUTO UPDATE`"] }]
              }
            ]
          }
        },
        {
          "action": "`ANALYZE TABLE ... DROP HISTOGRAM`",
          "result": "ヒストグラムを消す",
          "state": {
            "rows": [{ "name": "カラムのヒストグラム", "boxes": [] }]
          }
        }
      ]
    },
    {
      "name": "`AUTO UPDATE` を付けずに作る (`MANUAL UPDATE` と同じ)",
      "point": "`UPDATE HISTOGRAM` を実行するまで作り直さない",
      "start": {
        "rows": [{ "name": "カラムのヒストグラム", "boxes": [] }]
      },
      "steps": [
        {
          "action": "`ANALYZE TABLE ... UPDATE HISTOGRAM`",
          "result": "ヒストグラムを作る",
          "state": {
            "rows": [
              {
                "name": "カラムのヒストグラム",
                "boxes": [{ "name": "ヒストグラム", "id": "h", "tags": ["`MANUAL UPDATE`"] }]
              }
            ]
          }
        },
        {
          "action": "`ANALYZE TABLE` (ヒストグラムの指定なし) でテーブルの統計を計算し直す",
          "result": "作り直さない",
          "state": {
            "rows": [
              {
                "name": "カラムのヒストグラム",
                "boxes": [{ "name": "ヒストグラム", "id": "h", "tags": ["`MANUAL UPDATE`"] }]
              }
            ]
          }
        },
        {
          "action": "ストレージエンジンが背景でテーブルの統計を計算し直す",
          "result": "作り直さない",
          "state": {
            "rows": [
              {
                "name": "カラムのヒストグラム",
                "boxes": [{ "name": "ヒストグラム", "id": "h", "tags": ["`MANUAL UPDATE`"] }]
              }
            ]
          }
        },
        {
          "action": "`ANALYZE TABLE ... UPDATE HISTOGRAM`",
          "result": "作り直す",
          "state": {
            "rows": [
              {
                "name": "カラムのヒストグラム",
                "boxes": [{ "name": "ヒストグラム", "id": "h", "tags": ["`MANUAL UPDATE`"] }]
              }
            ]
          }
        }
      ]
    }
  ]
}
```
