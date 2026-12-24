package kvlite_test

import (
	"os"
	"testing"

	"github.com/Issaminu/kvlite/internal/fileio"
)

func TestMain(m *testing.M) {
	fileio.SkipDriveCacheFlushForTesting = true
	os.Exit(m.Run())
}
