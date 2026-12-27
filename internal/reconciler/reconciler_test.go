package reconciler

import "testing"

func msg(id string, kv ...string) any {
	f := make([]any, len(kv))
	for i, s := range kv {
		f[i] = s
	}
	return []any{id, f}
}

// A malformed entry must not become a row (a zero row would take idempotency key 0).
func TestMalformedEntriesLeftOut(t *testing.T) {
	reply := []any{[]any{"log", []any{
		msg("1-0", "id", "7", "src", "1", "dst", "2", "amt", "5", "ok", "1"),
		msg("2-0", "id", "x", "src", "1", "dst", "2", "amt", "5", "ok", "1"),
		msg("3-0", "src", "1", "dst", "2", "amt", "5", "ok", "1"),
		msg("4-0", "t", "b", "id", "8", "auc", "1", "bidder", "3", "amt", "20", "res", "1||100|20", "dl", "200"),
		msg("5-0", "t", "b", "id", "9", "auc", "1", "bidder", "3", "amt", "20", "res", "1|100", "dl", "200"),
	}}}
	all := parse(reply)
	es, bs := split(all)
	if len(all) != 5 || len(es) != 1 || es[0].id != 7 || len(bs) != 1 || bs[0].id != 8 || bs[0].res.TsUs != 100 {
		t.Fatalf("%d entries, transfers %+v, bids %+v", len(all), es, bs)
	}
}
