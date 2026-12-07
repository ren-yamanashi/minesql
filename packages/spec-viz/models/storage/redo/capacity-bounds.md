---
from:
  - 011_storage/005_redo/redo_log.md#空きの確認とチェックポイント
---

```yaml
ranges:
  axis: 前回のチェックポイントの LSN からの距離 (容量 100 MiB の例の値。並びの順だけを描き、長さの比は描かない)
  length: 7
  rows:
    - name: 書き出しを速め始める境
      spans:
        - { from: 0, to: 1, name: "81281024" }
    - name: 同期の書き出しの境
      spans:
        - { from: 0, to: 2, name: "87086592" }
    - name: 空きの確認の容量
      spans:
        - { from: 0, to: 3, name: "87417344" }
    - name: 積極的なチェックポイントの境
      spans:
        - { from: 0, to: 4, name: "89989632" }
    - name: ほかのスレッドの容量 (C)
      spans:
        - { from: 0, to: 5, name: "92892672" }
    - name: 空きの確認の余白 (M)
      spans:
        - { from: 3, to: 5, name: "5474908" }
    - name: 書き込みのスレッドの容量
      spans:
        - { from: 0, to: 6, name: "97781760" }
    - name: 書き込みのスレッドだけが使える分
      spans:
        - { from: 5, to: 6, name: "4889088" }
    - name: 論理容量
      spans:
        - { from: 0, to: 7, name: "98109440" }
  brackets:
    - over: "87417344"
      label: 新しい変更を始めるスレッドは、今の LSN がチェックポイントの LSN より 87417344 (約 83.4 MiB) 以上進むと待つ
    - over: "4889088"
      label: 残りの 5% は、書き込みのスレッドだけが使える
```
