package neutrino

// This file holds the entry points of the filter peer swarm: the fixed corpus,
// a reproducible swarm campaign, the replay of one seed and a fuzz target over
// the same runner.

import (
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"

	"github.com/btcsuite/btclog"
	"github.com/stretchr/testify/require"
)

var (
	// cfhSwarmRuns is the number of seeds TestCFHeaderPeerSwarmDSTSwarm
	// runs.
	cfhSwarmRuns = flag.Int("cfh.swarm", 64,
		"number of seeds in TestCFHeaderPeerSwarmDSTSwarm")

	// cfhSwarmSeed seeds the swarm campaign's seed generator.
	cfhSwarmSeed = flag.Uint64("cfh.seed", 1,
		"seed of the filter peer swarm generator")

	// cfhSwarmLag lets the swarm generator turn on honest lag.
	cfhSwarmLag = flag.Bool("cfh.lag", false,
		"let filter peer swarm seeds enable honest lag")

	// cfhReplay is a hex seed for TestCFHeaderPeerSwarmDSTReplay.
	cfhReplay = flag.String("cfh.replay", "",
		"hex seed replayed by TestCFHeaderPeerSwarmDSTReplay")

	// cfhLog enables production logging when replaying a seed.
	cfhLog = flag.Bool("cfh.log", false,
		"log filter sync output in TestCFHeaderPeerSwarmDSTReplay")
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

// cfhRegressionSeeds are seeds that found a bug, each kept with its mode.
var cfhRegressionSeeds = []string{
	// Two honest peers reconnect during the checkpoint round while a
	// byzantine peer answers alone with a forged checkpoint, which the
	// Syncer used to settle on.
	"7b4b6ae57d157d04f88c67340adea0e5e2d14756c91587f211c49b888cbf" +
		"e2f427f774b500c25b1275bc5f1dd81a890e",

	// Production bans two byzantine peers in one effect, in map order,
	// which the world used to log in that order.
	"ee0f38f06666889c91c902b7cb",

	// A peer comes back from a leave at the same instant a round it
	// started times out, so the two used to race.
	"2675faa5f1320728238a32422025f1f5c9cf674f41",

	// An honest peer misses the follow-up query during checkpoint
	// conflict resolution, and the byzantine peer left used to settle
	// the conflict on its own forged list.
	"ad6d4237222d3174307539387d38373263",

	// Two honest peers serve a round and disconnect before the next
	// block's round, which used to go to the byzantine peer left with a
	// quorum of one and write its headers.
	"427521bbc0529ed833",

	// With a corrupted filter tip, one honest peer leaves mid-round, so
	// the byzantine peer agreeing with the store ties the honest peer that
	// answers. A tie must not ban the honest peer.
	"c439d0a5f3683cbd7a2a51a59a40a3e36e8a46b09412c1a246ea380c",

	// Every honest peer leaves during a checkpoint round and comes back
	// after the next uncheckpointed round noted who to ask, once the
	// earlier round's peers stopped counting. The byzantine peer that was
	// up answered alone with a quorum of one and wrote its forged tip.
	"e25f2ae731300202ff586367593238e8",
}

// cfhSeeds returns the corpus plus every regression seed.
func cfhSeeds(t testing.TB) [][]byte {
	var seeds [][]byte
	for _, encoded := range append(cfhCorpus, cfhRegressionSeeds...) {
		seed, err := hex.DecodeString(encoded)
		require.NoError(t, err)
		seeds = append(seeds, seed)
	}

	return seeds
}

// TestCFHeaderPeerSwarmDST runs every corpus and regression seed twice and
// requires the same result both times.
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

// cfhSwarmSeedFrom derives the next seed of a campaign. Honest lag stays off
// unless -cfh.lag is set.
func cfhSwarmSeedFrom(rng *rand.Rand, lag bool) []byte {
	seed := make([]byte, 2+rng.IntN(cfhMaxOps))
	for i := range seed {
		seed[i] = byte(rng.Uint32())
	}
	if !lag {
		seed[1] &^= byte(cfhLag)
	}

	return seed
}

// TestCFHeaderPeerSwarmDSTSwarm runs a reproducible swarm campaign. Each seed
// draws its own mode, peers and fault classes. Set the count with -cfh.swarm
// and the generator with -cfh.seed.
func TestCFHeaderPeerSwarmDSTSwarm(t *testing.T) {
	rng := rand.New(rand.NewPCG(*cfhSwarmSeed, 0))
	for i := 0; i < *cfhSwarmRuns; i++ {
		seed := cfhSwarmSeedFrom(rng, *cfhSwarmLag)
		result := runCFHSwarm(t, seed)
		if result.Failure != "" {
			t.Fatalf("swarm seed %d failed after %d runs: %s", i,
				i+1, result.describe(seed))
		}

		// Run a sample twice, so a campaign also catches a seed that
		// wouldn't replay.
		if i%64 == 0 {
			require.Equal(t, result, runCFHSwarm(t, seed),
				"swarm seed %d didn't replay", i)
		}
	}
}

// TestCFHeaderPeerSwarmDSTReplay replays one seed given with -cfh.replay, for
// example one printed by a failing campaign. Add -cfh.log for logs.
func TestCFHeaderPeerSwarmDSTReplay(t *testing.T) {
	if *cfhReplay == "" {
		t.Skip("no -cfh.replay seed")
	}
	seed, err := hex.DecodeString(*cfhReplay)
	require.NoError(t, err)

	if *cfhLog {
		logger := btclog.NewBackend(os.Stderr).Logger("CFH")
		logger.SetLevel(btclog.LevelDebug)
		UseLogger(logger)
		t.Cleanup(func() { UseLogger(btclog.Disabled) })
	}

	result := runCFHSwarm(t, seed)
	for _, line := range result.Log {
		t.Log(line)
	}
	require.Empty(t, result.Failure, result.describe(seed))
	require.Equal(t, result, runCFHSwarm(t, seed),
		"same seed produced a different run")
}

// FuzzCFHeaderPeerSwarmDST runs the swarm on fuzzer inputs.
func FuzzCFHeaderPeerSwarmDST(f *testing.F) {
	for _, seed := range cfhSeeds(f) {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed []byte) {
		// The lag class stays off unless -cfh.lag is set, as in the
		// swarm, since the residual it shows is known.
		if len(seed) > 1 && !*cfhSwarmLag {
			seed = slices.Clone(seed)
			seed[1] &^= byte(cfhLag)
		}

		first := runCFHSwarm(t, seed)
		require.Empty(t, first.Failure, first.describe(seed))

		// Determinism is checked on the corpus. Re-run a sample of
		// generated inputs too, keyed by content so a saved input
		// replays the same way.
		if sha256.Sum256(seed)[0]%16 == 0 {
			require.Equal(t, first, runCFHSwarm(t, seed))
		}
	})
}

// cfhLagSeed turns on honest lag. Both honest peers lack the new block, so
// the byzantine peer is the only one that answers, and the quorum lets its
// forged filter header through.
const cfhLagSeed = "40e341bac77e14f1c48b8b027895090a1c029841" +
	"62d560608c5d67109eb9f924cbf7"

// TestCFHeaderPeerSwarmHonestLag shows that the swarm finds the residual the
// quorum leaves open when its lag class is on: if no honest peer has a block
// when we ask for it, a byzantine reply is written. The default swarm keeps
// the class off so it can find everything else.
func TestCFHeaderPeerSwarmHonestLag(t *testing.T) {
	seed, err := hex.DecodeString(cfhLagSeed)
	require.NoError(t, err)
	require.NotZero(t, decodeCFHSeed(seed).faults&cfhLag)

	result := runCFHSwarm(t, seed)
	require.Contains(t, result.Failure, "forged filter header",
		result.describe(seed))
}
