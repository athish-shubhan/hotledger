package designs_test

import (
	"testing"

	"hotledger/internal/designs"
	"hotledger/internal/model"
)

// Every design has no store behind it here: an invalid request must be refused before the design looks for one.
func TestInvalidTransferRefused(t *testing.T) {
	ledgers := map[string]designs.Ledger{
		"rowlock": &designs.RowLock{}, "condupdate": &designs.CondUpdate{}, "escrow": &designs.Escrow{},
		"mysql-rowlock": &designs.MySQLRowLock{}, "mysql-condupdate": &designs.MySQLCond{},
		"redislua": &designs.RedisLua{}, "kafka": &designs.KafkaSW{}, "tigerbeetle": &designs.TigerBeetle{},
	}
	invalid := map[string]model.Transfer{
		"zero":     {ID: 1, Src: 1, Dst: 2},
		"negative": {ID: 2, Src: 1, Dst: 2, Amount: -5},
		"self":     {ID: 3, Src: 1, Dst: 1, Amount: 5},
	}
	for name, l := range ledgers {
		for kind, tr := range invalid {
			t.Run(name+"/"+kind, func(t *testing.T) {
				if o, err := l.Transfer(t.Context(), tr); err == nil || o != model.Unknown {
					t.Fatalf("got %v, %v", o, err)
				}
			})
		}
	}
}

// The writer's side of design 5: a bad command already in the log is refused at decode.
func TestInvalidTransferInLogRefused(t *testing.T) {
	_, val := designs.EncodeTransfer(model.Transfer{ID: 1, Src: 1, Dst: 2, Amount: -5}, 0)
	if _, _, err := designs.DecodeTransfer(val); err == nil {
		t.Fatal("negative amount decoded")
	}
}
