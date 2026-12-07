---
from:
  - 011_storage/004_btree/btree.md#レコード
---

```yaml
band:
  unit: item
  above:
    - "例: (id INT 主キー、name VARCHAR(10) NOT NULL)"
  rows:
    - name: リーフノードの先頭からのオフセット
      cells:
        - name: infimum (94〜)
          text: 13 バイト。起点 99、次のレコードへの値 27
        - name: supremum (107〜)
          text: 13 バイト。起点 112、次のレコードへの値 0
        - name: 長さの配列 (120)
          text: 1 バイト。name の長さ 2
        - name: ヘッダー (121〜)
          text: 5 バイト。通し番号 2、次のレコードへの値 25
        - name: データ (126〜)
          text: 19 バイト。id、トランザクション ID、ロールバックポインタ、name。起点 126
        - name: 長さの配列 (145)
          text: 1 バイト。name の長さ 1
        - name: ヘッダー (146〜)
          text: 5 バイト。通し番号 3、次のレコードへの値 65497
        - name: データ (151〜)
          text: 18 バイト。id、トランザクション ID、ロールバックポインタ、name。起点 151
  brackets:
    - { from: infimum (94〜), to: supremum (107〜), label: infimum と supremum }
    - { from: 長さの配列 (120), to: データ (126〜), label: "行 (1, 'ab')" }
    - { from: 長さの配列 (145), to: データ (151〜), label: "行 (2, 'c')" }
```
