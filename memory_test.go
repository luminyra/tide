package tide_test

import (
	"testing"

	"github.com/luminyra/dove"
	"github.com/luminyra/tide"
	"github.com/luminyra/tide/tidetest"
)

func TestMemoryStore(t *testing.T) {
	tidetest.Run(t, tidetest.Harness{
		Store: func(*testing.T) tide.Store { return tide.NewMemoryStore() },
		Staged: func(_ *testing.T, s tide.Store) []dove.Message {
			return s.(*tide.MemoryStore).Messages()
		},
	})
}
