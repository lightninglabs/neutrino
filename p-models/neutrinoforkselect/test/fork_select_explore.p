// fork_select_explore.p - nondeterministic exploration of header discovery
// against orphaned tips, planted anchors and late replies.
//
// The explorer runs rounds the way the driver does:
//
//   1. Discovery fans out: every peer that is not quarantined gets a
//      request from DiscoveryStart, with the rule's locator.
//   2. Each peer answers. An honest peer may first deliver a late reply,
//      its answer to an earlier request, which the driver reads against the
//      current one. A byzantine peer answers honestly, stays silent, or, up
//      to ExplorePlants times, names a bogus anchor after the start.
//   3. The driver reads each reply with ReadReply. A match names the next
//      anchor. A fork sends the peer to the serial path, which reorgs onto
//      the honest chain since it has more work. A dispute rejects the
//      contradicted anchor and the anchors above it. A request left without a match times out and quarantines its
//      peer for ExploreQuarantine rounds.
//   4. One range commits: the stored chain extends to the lowest anchor
//      above it, if that anchor is honest, the stored tip is honest, and a
//      peer that is not quarantined can serve it. The checker may hold a
//      commit back, up to ExploreLag times, as staged ranges wait in
//      production. A bogus anchor's range never commits: it was staged from
//      the reply that named it.
//
// ForkSafety checks that only a bogus anchor is ever rejected. The explorer
// asserts that every schedule ends synced to the honest tip within
// ExploreMaxRounds: liveness with two honest peers.
//
// The configurations:
//
//   * tcForkFixed runs the shipped design with every fault on and must find
//     nothing.
//   * tcForkMasterOrphan and tcForkFullLocatorOrphan start on an orphaned
//     tip under the two dropping rules and must stall.
//   * tcForkMasterBogus runs master against a planted anchor and must stall.
//   * tcForkNoAnchorLocator runs the fix without anchors in the locator and
//     must stall: an honest peer answers from the stored tip, short of a
//     bogus anchor two spans up.
//   * tcForkStartOnlyDispute runs the second version of the fix, which
//     checks only the header at the start height, and must stall: a
//     byzantine peer names two bogus anchors in a row, and honest replies
//     reach the lower one but not the start.
//   * tcForkNoDisputeCheck runs the first version of the fix with late
//     replies and must reject an honest anchor.

event eAnchorRejected: (height: int, branch: int);

// ExploreTip is the honest chain's tip.
fun ExploreTip(): int { return 8; }

// ExploreCap is the number of headers a reply carries, and the span between
// anchors. Production's is 2,000.
fun ExploreCap(): int { return 2; }

// ExploreFork is the last height the orphaned branch shares with the honest
// chain, and ExploreOrphanTip is the orphaned tip.
fun ExploreFork(): int { return 2; }
fun ExploreOrphanTip(): int { return 4; }

// ExploreQuarantine is how many rounds a timed out peer sits out.
fun ExploreQuarantine(): int { return 2; }

// ExplorePlants bounds the bogus anchors a byzantine peer names.
fun ExplorePlants(): int { return 2; }

// ExploreLag bounds the commits the checker may hold back.
fun ExploreLag(): int { return 3; }

// ExploreMaxRounds bounds the rounds before a schedule must be synced.
fun ExploreMaxRounds(): int { return 24; }

type ForkConfig = (rule: ForkRule, orphan: bool, byzantine: bool,
    late: bool);

type ExplorePeer = (honest: bool, out: int, last: Reply, answered: bool);

spec ForkSafety observes eAnchorRejected {
    start state Watch {
        on eAnchorRejected do (rejected: (height: int, branch: int)) {
            assert rejected.branch != BranchHonest(),
                format("rejected honest anchor at height {0}",
                    rejected.height);
        }
    }
}

machine ForkExplorer {
    var cfg: ForkConfig;
    var view: NodeView;
    var peers: seq[ExplorePeer];
    var plants: int;
    var lag: int;
    var lateLeft: int;

    start state Init {
        entry (config: ForkConfig) {
            var h: int;

            cfg = config;
            lag = ExploreLag();
            lateLeft = 2;
            while (h <= ExploreFork()) {
                view.stored += (h, BranchHonest());
                h = h + 1;
            }
            if (cfg.orphan) {
                while (h <= ExploreOrphanTip()) {
                    view.stored += (h, BranchOrphan());
                    h = h + 1;
                }
            }
            peers += (0, (honest = true, out = 0,
                last = (prev = 0, count = 0), answered = false));
            peers += (1, (honest = true, out = 0,
                last = (prev = 0, count = 0), answered = false));
            if (cfg.byzantine) {
                peers += (2, (honest = false, out = 0,
                    last = (prev = 0, count = 0), answered = false));
            }
            goto Rounds;
        }
    }

    state Rounds {
        entry {
            var round: int;

            while (round < ExploreMaxRounds()) {
                if (Synced()) {
                    goto Done;
                }
                Discover();
                Commit();
                Tick();
                round = round + 1;
            }
            assert Synced(), format("stalled at stored tip {0} with anchors {1}",
                StoreTip(view), view.anchors);
        }
    }

    state Done {}

    // Synced reports whether the store holds the honest chain to its tip.
    fun Synced(): bool {
        var h: int;

        if (StoreTip(view) != ExploreTip()) {
            return false;
        }
        while (h <= ExploreTip()) {
            if (view.stored[h] != BranchHonest()) {
                return false;
            }
            h = h + 1;
        }
        return true;
    }

    // Discover sends one discovery round to every available peer, in an
    // order the checker picks, and reads each answer.
    fun Discover() {
        var origin: Block;
        var locator: seq[Block];
        var first: int;
        var n: int;
        var i: int;
        var matched: bool;

        if (Synced()) {
            return;
        }
        origin = DiscoveryStart(view);
        if (origin.height >= ExploreTip()) {
            return;
        }
        locator = BuildLocator(cfg.rule, view, origin);
        first = choose(sizeof(peers));
        while (n < sizeof(peers)) {
            i = (first + n) % sizeof(peers);
            n = n + 1;
            if (peers[i].out > 0) {
                continue;
            }

            // Every reply this round is read against the same request, so a
            // reply that moved the start leaves the rest to the next round.
            if (origin != DiscoveryStart(view)) {
                return;
            }
            if (peers[i].honest) {
                matched = AnswerHonest(i, origin, locator);
            } else {
                matched = AnswerByzantine(i, origin, locator);
            }
            if (!matched) {
                peers[i].out = ExploreQuarantine();
            }
        }
    }

    // AnswerHonest delivers an honest peer's late reply, if the checker
    // picks one, then its answer. It reports whether the request ended
    // without a timeout.
    fun AnswerHonest(i: int, origin: Block, locator: seq[Block]): bool {
        var reply: Reply;

        if (cfg.late && lateLeft > 0 && peers[i].answered && $) {
            lateLeft = lateLeft - 1;
            if (Apply(origin, peers[i].last)) {
                return true;
            }
        }
        reply = HonestReply(locator, ExploreTip(), ExploreCap());
        peers[i].last = reply;
        peers[i].answered = true;
        return Apply(origin, reply);
    }

    // AnswerByzantine picks a byzantine peer's answer. It can name a bogus
    // anchor up to ExplorePlants times, from an honest start or from a
    // bogus anchor it named before.
    fun AnswerByzantine(i: int, origin: Block, locator: seq[Block]): bool {
        var pick: int;
        var bogus: int;

        pick = choose(3);
        bogus = origin.height + ExploreCap();
        if (pick == 0 && plants < ExplorePlants() && bogus < ExploreTip()) {
            // A well formed reply from the start whose last header is on
            // the bogus branch names a bogus anchor.
            plants = plants + 1;
            view.anchors[bogus] = BranchBogus();
            return true;
        }
        if (pick == 1) {
            return false;
        }
        return Apply(origin, HonestReply(locator, ExploreTip(),
            ExploreCap()));
    }

    // Apply reads reply against the request from start. It reports whether
    // the request ended.
    fun Apply(origin: Block, reply: Reply): bool {
        var read: Verdict;
        var verdict: ReplyVerdict;
        var h: int;

        read = ReadReply(cfg.rule, view, origin, reply);
        verdict = read.verdict;
        if (verdict == VerdictMatch) {
            if (reply.prev + reply.count > origin.height) {
                view.anchors[reply.prev + reply.count] = BranchHonest();
            }
            return true;
        }
        if (verdict == VerdictFork) {
            // The serial path follows the peer to its tip and reorgs, since
            // the honest chain has more work than the orphaned one.
            assert ExploreTip() > StoreTip(view),
                "the serial path reorged onto a chain with less work";
            h = ExploreFork() + 1;
            while (h <= StoreTip(view)) {
                view.stored[h] = BranchHonest();
                h = h + 1;
            }
            while (h <= ExploreTip()) {
                view.stored += (h, BranchHonest());
                h = h + 1;
            }
            view.anchors = default(map[int, int]);
            return true;
        }
        if (verdict == VerdictDispute) {
            // rejectAnchorsFrom: the contradicted anchor and every anchor
            // above it.
            foreach (h in keys(view.anchors)) {
                if (h >= read.height) {
                    announce eAnchorRejected, (height = h,
                        branch = view.anchors[h]);
                }
            }
            h = read.height;
            while (h <= ExploreTip()) {
                if (h in view.anchors) {
                    view.anchors -= (h);
                }
                h = h + 1;
            }
            return true;
        }
        return false;
    }

    // Commit extends the stored chain by one range, unless the checker holds
    // it back.
    fun Commit() {
        var next: int;
        var h: int;
        var tip: int;
        var server: bool;
        var i: int;

        tip = StoreTip(view);
        if (view.stored[tip] != BranchHonest()) {
            return;
        }
        next = -1;
        foreach (h in keys(view.anchors)) {
            if (h > tip && (next < 0 || h < next)) {
                next = h;
            }
        }
        if (next < 0 || view.anchors[next] != BranchHonest()) {
            return;
        }
        while (i < sizeof(peers)) {
            if (peers[i].honest && peers[i].out == 0) {
                server = true;
            }
            i = i + 1;
        }
        if (!server) {
            return;
        }
        if (lag > 0 && $) {
            lag = lag - 1;
            return;
        }
        h = tip + 1;
        while (h <= next) {
            view.stored += (h, BranchHonest());
            h = h + 1;
        }
        view.anchors -= (next);
    }

    // Tick counts quarantines down.
    fun Tick() {
        var i: int;

        while (i < sizeof(peers)) {
            if (peers[i].out > 0) {
                peers[i].out = peers[i].out - 1;
            }
            i = i + 1;
        }
    }
}

machine TestForkFixed {
    start state Init {
        entry {
            new ForkExplorer((rule = RuleFixed, orphan = $, byzantine = true,
                late = true));
        }
    }
}

machine TestForkMasterOrphan {
    start state Init {
        entry {
            new ForkExplorer((rule = RuleMaster, orphan = true,
                byzantine = false, late = false));
        }
    }
}

machine TestForkFullLocatorOrphan {
    start state Init {
        entry {
            new ForkExplorer((rule = RuleFullLocatorDrop, orphan = true,
                byzantine = false, late = false));
        }
    }
}

machine TestForkMasterBogus {
    start state Init {
        entry {
            new ForkExplorer((rule = RuleMaster, orphan = false,
                byzantine = true, late = false));
        }
    }
}

machine TestForkNoAnchorLocator {
    start state Init {
        entry {
            new ForkExplorer((rule = RuleNoAnchorLocator, orphan = false,
                byzantine = true, late = false));
        }
    }
}

machine TestForkStartOnlyDispute {
    start state Init {
        entry {
            new ForkExplorer((rule = RuleStartOnlyDispute, orphan = false,
                byzantine = true, late = false));
        }
    }
}

machine TestForkNoDisputeCheck {
    start state Init {
        entry {
            new ForkExplorer((rule = RuleNoDisputeCheck, orphan = false,
                byzantine = false, late = true));
        }
    }
}

test tcForkFixed [main=TestForkFixed]:
    assert ForkSafety in { TestForkFixed, ForkExplorer };
test tcForkMasterOrphan [main=TestForkMasterOrphan]:
    assert ForkSafety in { TestForkMasterOrphan, ForkExplorer };
test tcForkFullLocatorOrphan [main=TestForkFullLocatorOrphan]:
    assert ForkSafety in { TestForkFullLocatorOrphan, ForkExplorer };
test tcForkMasterBogus [main=TestForkMasterBogus]:
    assert ForkSafety in { TestForkMasterBogus, ForkExplorer };
test tcForkNoAnchorLocator [main=TestForkNoAnchorLocator]:
    assert ForkSafety in { TestForkNoAnchorLocator, ForkExplorer };
test tcForkStartOnlyDispute [main=TestForkStartOnlyDispute]:
    assert ForkSafety in { TestForkStartOnlyDispute, ForkExplorer };
test tcForkNoDisputeCheck [main=TestForkNoDisputeCheck]:
    assert ForkSafety in { TestForkNoDisputeCheck, ForkExplorer };
