package history

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOnlyATornLastLineIsSkipped(t *testing.T) {
	p := filepath.Join(t.TempDir(), "h.jsonl")
	for text, wantErr := range map[string]bool{"{\"id\":1}\n{\"id\":": false, "{\"id\":\n{\"id\":1}\n": true} {
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if ops, err := Read(p); (err != nil) != wantErr || !wantErr && len(ops) != 1 {
			t.Errorf("%q: %d ops, %v", text, len(ops), err)
		}
	}
}
