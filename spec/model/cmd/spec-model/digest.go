package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
)

// notStated は、項目の中の、項目の述べる内容ではない欄。変わっても MySQL と比べ直さない
var notStated = []string{"source", "links", "refs"}

// itemDigests は、MySQL と比べる対象になる項目の、述べる内容のハッシュを返す
func itemDigests(root map[string]any) (map[string]string, error) {
	digests := map[string]string{}
	for item, fields := range comparableItems(root) {
		stated := map[string]any{}
		for field, value := range fields {
			if !slices.Contains(notStated, field) {
				stated[field] = value
			}
		}
		data, err := json.Marshal(stated)
		if err != nil {
			return nil, fmt.Errorf("hash %s: %w", item, err)
		}
		sum := sha256.Sum256(data)
		digests[item] = hex.EncodeToString(sum[:])
	}
	return digests, nil
}

// printDigests は、dir のモジュールの項目のハッシュを、JSON で標準出力に書く
func printDigests(dir, root string) error {
	mod, err := loadModule(dir, root)
	if err != nil {
		return err
	}
	digests, err := itemDigests(mod.model.root)
	if err != nil {
		return err
	}
	out, err := json.Marshal(digests)
	if err != nil {
		return fmt.Errorf("write hashes: %w", err)
	}
	fmt.Println(string(out))
	return nil
}
