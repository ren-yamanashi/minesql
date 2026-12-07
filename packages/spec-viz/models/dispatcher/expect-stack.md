---
from:
  - 003_dispatcher/command_dispatcher.md#Expect ブロック
  - 003_dispatcher/command_dispatcher.md#構成要素
  - 003_dispatcher/reference/command_dispatcher_spec.md#Expect ブロック
---

```json
{
  "draw": "stack",
  "stack": {
    "top": "一番内側 (スタックの先頭)",
    "bottom": "外側",
    "empty": "開いている Expect ブロックはない",
    "pushed": "積んだ",
    "popped": "取り出した",
    "marked": "失敗状態"
  },
  "scenarios": [
    {
      "name": "`no_error` の中の `no_error`",
      "point": "内側の失敗は外側にも伝わる",
      "start": [],
      "steps": [
        {
          "action": "`Expect.Open` (`no_error`)",
          "result": "`Ok`",
          "state": [{ "label": "`no_error`", "status": "失敗状態でない" }]
        },
        {
          "action": "`StmtExecute` (成功する)",
          "result": "`StmtExecuteOk`",
          "state": [{ "label": "`no_error`", "status": "失敗状態でない" }]
        },
        {
          "action": "`Expect.Open` (`no_error`)",
          "result": "`Ok`",
          "state": [
            { "label": "`no_error`", "status": "失敗状態でない" },
            { "label": "`no_error`", "status": "失敗状態でない" }
          ]
        },
        {
          "action": "`StmtExecute` (エラーになる)",
          "result": "`Error` (SQL の実行エラー)",
          "state": [
            { "label": "`no_error`", "status": "失敗状態でない" },
            { "label": "`no_error`", "status": "失敗状態" }
          ]
        },
        {
          "action": "`Expect.Close`",
          "result": "`Error` (取り出したブロックの失敗理由)",
          "state": [{ "label": "`no_error`", "status": "失敗状態" }]
        },
        {
          "action": "`StmtExecute`",
          "result": "`Error` (事前判定で拒否する)",
          "state": [{ "label": "`no_error`", "status": "失敗状態" }]
        },
        {
          "action": "`Expect.Close`",
          "result": "`Error` (取り出したブロックの失敗理由)",
          "state": []
        }
      ]
    },
    {
      "name": "`no_error` の中の条件なし",
      "point": "条件なしのブロックが失敗を吸収し、外側は失敗しない",
      "start": [],
      "steps": [
        {
          "action": "`Expect.Open` (`no_error`)",
          "result": "`Ok`",
          "state": [{ "label": "`no_error`", "status": "失敗状態でない" }]
        },
        {
          "action": "`Expect.Open` (`EXPECT_CTX_EMPTY`。条件を付けない)",
          "result": "`Ok`",
          "state": [
            { "label": "`no_error`", "status": "失敗状態でない" },
            { "label": "条件なし", "status": "失敗状態でない" }
          ]
        },
        {
          "action": "`StmtExecute` (エラーになる)",
          "result": "`Error` (SQL の実行エラー)",
          "state": [
            { "label": "`no_error`", "status": "失敗状態でない" },
            { "label": "条件なし", "status": "失敗状態でない" }
          ]
        },
        {
          "action": "`Expect.Close`",
          "result": "`Ok`",
          "state": [{ "label": "`no_error`", "status": "失敗状態でない" }]
        },
        {
          "action": "`StmtExecute` (成功する)",
          "result": "`StmtExecuteOk`",
          "state": [{ "label": "`no_error`", "status": "失敗状態でない" }]
        },
        {
          "action": "`Expect.Close`",
          "result": "`Ok`",
          "state": []
        }
      ]
    },
    {
      "name": "条件なしの中の `no_error`",
      "point": "内側は失敗するが、外側は影響を受けない",
      "start": [],
      "steps": [
        {
          "action": "`Expect.Open` (条件を付けない)",
          "result": "`Ok`",
          "state": [{ "label": "条件なし", "status": "失敗状態でない" }]
        },
        {
          "action": "`Expect.Open` (`no_error`)",
          "result": "`Ok`",
          "state": [
            { "label": "条件なし", "status": "失敗状態でない" },
            { "label": "`no_error`", "status": "失敗状態でない" }
          ]
        },
        {
          "action": "`StmtExecute` (エラーになる)",
          "result": "`Error` (SQL の実行エラー)",
          "state": [
            { "label": "条件なし", "status": "失敗状態でない" },
            { "label": "`no_error`", "status": "失敗状態" }
          ]
        },
        {
          "action": "`Expect.Close`",
          "result": "`Error` (取り出したブロックの失敗理由)",
          "state": [{ "label": "条件なし", "status": "失敗状態でない" }]
        },
        {
          "action": "`StmtExecute` (成功する)",
          "result": "`StmtExecuteOk`",
          "state": [{ "label": "条件なし", "status": "失敗状態でない" }]
        },
        {
          "action": "`Expect.Close`",
          "result": "`Ok`",
          "state": []
        }
      ]
    },
    {
      "name": "失敗中のブロックの中の `Expect.Open`",
      "point": "失敗状態のブロックを積んだうえで `Error` を返す (対応する `Close` で正しく取り出せるようにするため)",
      "start": [],
      "steps": [
        {
          "action": "`Expect.Open` (`no_error`)",
          "result": "`Ok`",
          "state": [{ "label": "`no_error`", "status": "失敗状態でない" }]
        },
        {
          "action": "`StmtExecute` (エラーになる)",
          "result": "`Error` (SQL の実行エラー)",
          "state": [{ "label": "`no_error`", "status": "失敗状態" }]
        },
        {
          "action": "`Expect.Open` (`no_error`)",
          "result": "`Error`",
          "state": [{ "label": "`no_error`", "status": "失敗状態" }, { "status": "失敗状態" }]
        },
        {
          "action": "`StmtExecute`",
          "result": "`Error` (事前判定で拒否する)",
          "state": [{ "label": "`no_error`", "status": "失敗状態" }, { "status": "失敗状態" }]
        },
        {
          "action": "`Expect.Close`",
          "result": "`Error` (取り出したブロックの失敗理由)",
          "state": [{ "label": "`no_error`", "status": "失敗状態" }]
        },
        {
          "action": "`Expect.Close`",
          "result": "`Error` (取り出したブロックの失敗理由)",
          "state": []
        }
      ]
    }
  ]
}
```
