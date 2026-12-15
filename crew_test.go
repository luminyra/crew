package crew_test

import (
	"testing"

	"github.com/luminyra/crew"
	"github.com/luminyra/crew/crewtest"
	"github.com/luminyra/dove"
	"github.com/luminyra/tide"
)

func memoryHarness() crewtest.Harness {
	return crewtest.Harness{
		Stores: func(t *testing.T) (tide.Store, crew.Store) { return tide.NewMemoryStore(), crew.NewMemoryStore() },
		Reopen: func(t *testing.T, ts tide.Store, cs crew.Store) (tide.Store, crew.Store) { return ts, cs },
		Staged: func(t *testing.T, ts tide.Store) []dove.Message { return ts.(*tide.MemoryStore).Messages() },
	}
}

func TestMemory(t *testing.T) {
	crewtest.Run(t, memoryHarness())
}
