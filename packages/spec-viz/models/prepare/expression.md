---
from:
  - 008_prepare/prepare.md#カラム参照と式
  - 008_prepare/prepare.md#式が自分を解決する形
drawing: tree
tags:
  plus:
    - 子の型から自分の型を決める
    - 解決済み
  a:
    - 名前解決コンテキストから自分のテーブルとカラムの位置を決めて型を得る
    - 解決済み
  one:
    - 整数リテラルは整数
    - 解決済み
---

```mermaid
flowchart TD
    plus["演算子: `+`"] --> a["カラム参照: `a`"]
    plus --> one["リテラル: `1`"]
```
