package writer

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"hotledger/internal/designs"
	"hotledger/internal/model"
)

// Bid A is sent before the deadline but reaches the log after bid B, which was sent after it. B is refused as
// closed; A, decided later, must be refused too. Stamped by the clients, A would have been accepted.
func TestBidStampsFollowLogOrder(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, designs.BidTopic), appendTime)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumeTopics(designs.BidTopic))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	sent := time.Now()
	deadline := sent.Add(50 * time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	for _, p := range []struct {
		bid model.Bid
		at  time.Time // the client's own stamp
	}{{model.Bid{ID: 2, Auction: 1, Bidder: 2, Amount: 500}, time.Now()}, {model.Bid{ID: 1, Auction: 1, Bidder: 1, Amount: 101}, sent}} {
		key, val := designs.EncodeBid(p.bid, p.at.UnixNano())
		if err := cl.ProduceSync(t.Context(), &kgo.Record{Topic: designs.BidTopic, Key: key, Value: val, Timestamp: p.at}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	var cmds []bcmd
	for len(cmds) < 2 {
		fs := cl.PollFetches(t.Context())
		if err := fs.Err(); err != nil {
			t.Fatal(err)
		}
		for _, r := range fs.Records() {
			b, enq, err := designs.DecodeBid(r.Value)
			if err != nil {
				t.Fatal(err)
			}
			ts, err := appendTimeUs(r)
			if err != nil {
				t.Fatal(err)
			}
			cmds = append(cmds, bcmd{b, ts, enq})
		}
	}
	st := map[int64]model.AuctionState{1: {ID: 1, High: 100, Bidder: 9, DeadlineUs: deadline.UnixMicro(), HardEndUs: deadline.Add(time.Minute).UnixMicro()}}
	res, changed := decideBids(model.DefaultAuctionRules(), st, cmds)
	if res[0].Reason != model.ReasonClosed || res[1].Reason != model.ReasonClosed || len(changed) != 0 {
		t.Fatalf("B %+v, then A %+v", res[0], res[1])
	}
}

func TestClientStampedBidRefused(t *testing.T) {
	if _, err := appendTimeUs(&kgo.Record{Topic: designs.BidTopic, Timestamp: time.Now()}); err == nil {
		t.Fatal("a record without the broker's append time was accepted")
	}
}
