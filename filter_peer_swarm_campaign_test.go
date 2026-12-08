package neutrino

// This file holds the entry points of the filter peer swarm.

import (
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// cfhCorpus is the fixed corpus, drawn from the generator with -cfh.seed=7.
// Each entry is a hex seed.
var cfhCorpus = []string{
	"e20a74c61187636780e634688ad7a6415ccf3bc2d9a096771dd4b2e3" +
		"e7a2dfe9",
	"602dbe6ba4f5ba560a2fe25df659e768",
	"f744b81381b37b354315004600571777592899e72c8350fbfcd0ddab",
	"a97d4b376b2d4f75a3876da6f6f086",
	"ee0f67f0e8f5694ba70e9d42e461598f9ad4ef1966889c91c902b798" +
		"9be71f75edb59592de723de6d9bf084ecb",
	"71193c84a252614cb6ad5a5bb09c896f6f13c7b39cb92f4c6f5b4fb3" +
		"10f4e466cbd0f831db44f609",
	"cb131876918608",
	"5373d3f6c6e5fee9d3d0d728934f",
	"e47ab89fd385c62d5115477e9b8072",
	"c01d67fe3d3b625d9bf3180f02ce31298bf8c63556b3ce04d6bbf35c" +
		"6e7f138e1d71",
	"443dd3b4463504",
	"aa75faa5f137c4078534078cc605230220c7d2f5d0401b8a7da16d71" +
		"f1f5ecc9cf674f35b87dd3ecfc4ff6b3d2f98036",
	"c835f7034de38d0493a84ad76dec3640bcd3a78a4b",
}

// cfhSeeds returns the corpus.
func cfhSeeds(t testing.TB) [][]byte {
	var seeds [][]byte
	for _, encoded := range cfhCorpus {
		seed, err := hex.DecodeString(encoded)
		require.NoError(t, err)
		seeds = append(seeds, seed)
	}

	return seeds
}

// TestCFHeaderPeerSwarmDST runs every corpus seed twice and requires the
// same result both times.
func TestCFHeaderPeerSwarmDST(t *testing.T) {
	for _, seed := range cfhSeeds(t) {
		t.Run(fmt.Sprintf("%x", seed), func(t *testing.T) {
			first := runCFHSwarm(t, seed)
			require.Empty(t, first.Failure, first.describe(seed))
			second := runCFHSwarm(t, seed)
			require.Equal(t, first, second,
				"same seed produced a different run")
		})
	}
}
