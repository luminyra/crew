package crew

import "testing"

// Measure interrupt-only polls of a full worker between lease renewals.
func BenchmarkPollRunning1000(b *testing.B) {
	h, _, _ := newTestHub(b, NewMemoryStore(), nil)
	ctx := b.Context()
	o, err := h.Open(ctx, "worker", Open{})
	if err != nil {
		b.Fatal(err)
	}
	for i := range 1000 {
		if _, err := h.Enqueue(ctx, Enqueue{Kind: "shell", Payload: i}); err != nil {
			b.Fatal(err)
		}
	}
	for n := 0; n < 1000; {
		batch, err := h.Poll(ctx, o.Session, 32, 0)
		if err != nil || len(batch.Commands) == 0 {
			b.Fatalf("poll after %d commands: %v", n, err)
		}
		for _, a := range batch.Commands {
			if _, err := h.Ack(ctx, o.Session, Ref{Kind: a.Kind, ID: a.ID, Delivery: a.Delivery}); err != nil {
				b.Fatal(err)
			}
			n++
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := h.Poll(ctx, o.Session, 0, 0); err != nil {
			b.Fatal(err)
		}
	}
}
