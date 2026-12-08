// filter_tip_explore.p - nondeterministic exploration of the uncheckpointed
// cfheaders write rule.
//
// The explorer runs rounds of getUncheckpointedCFHeaders for one new block.
// In each round the checker chooses what every peer does:
//
//   * an honest peer answers with the honest filter header, disconnects and
//     comes back up to ExploreMaxDown rounds later (zero means it's redialed
//     before the round ends, on a new connection), answers but misses the
//     follow-up filter query, or, in the lag
//     configuration, stays silent because it doesn't have the block yet;
//   * a byzantine peer answers with a forged header or the honest one, stays
//     silent, disconnects, reconnects within the round, or connects late and
//     answers.
//
// Honest faults draw on a budget, so every schedule ends with the honest peers
// connected and answering. Byzantine peers never run out.
//
// ExploreMaxDown is below ExploreHoldRounds. That's the assumption the quorum
// rests on: an honest peer that leaves comes back and answers before it stops
// counting. Production meets it when an honest peer that drops is redialed or
// replaced within cfHeaderQuorumHold, which only an eclipse prevents.
//
// FilterTipSafety checks that a written filter header is the honest one and
// that only byzantine peers are banned. The explorer itself asserts that a
// schedule writes within ExploreMaxRounds, which is liveness under an honest
// majority.
//
// The configurations:
//
//   * tcFilterTipQuorum2v1 runs the shipped rule and must find nothing.
//   * tcFilterTipQuorum3v2 does the same with three honest and two
//     byzantine peers.
//   * tcFilterTipAnyReply runs the rule from before the quorum and must find
//     a forged write: every honest peer disconnects and one byzantine reply
//     is enough.
//   * tcFilterTipNoHold runs the quorum but forgets the peers that left once
//     a round ends, and must find a forged write: the honest peers stay down
//     for a second round, which then counts only the byzantine reply.
//   * tcFilterTipForgetDropped runs the shipped rule except that a peer
//     mismatch resolution disconnects for missing the filter query doesn't
//     count as having left, and must find a forged write: the honest peer
//     that disagreed is gone in the next round, which counts only the
//     byzantine reply.
//   * tcFilterTipNoRenew runs the shipped rule except that a peer that leaves
//     again while it still counts keeps its first deadline, and must find a
//     forged write: an honest peer that comes back and leaves again stops
//     counting while it's still away. The shipped rule renews the deadline,
//     at the cost that a peer that leaves every time it's asked counts for
//     as long as it keeps doing so.
//   * tcFilterTipLag runs the shipped rule with honest peers that can lag
//     behind the block, and must find a forged write. That's the residual
//     the quorum doesn't close: a byzantine peer that has a block before any
//     honest peer does is the only one that can answer for it.
//
// scripts/check.sh runs the first two expecting no bug and the rest expecting
// a forged write, so each part of the rule is shown to matter.

event eTipWritten: int;
event eTipBanned: (peer: int, honest: bool);

// ExploreMaxDown bounds how many rounds an honest peer stays disconnected.
// Production redials a permanent peer every ConnectionRetryInterval, 5s,
// against rounds of up to cfHeaderCollectTries * cfHeaderCollectTimeout, 6s,
// plus the Syncer's 3s retry.
fun ExploreMaxDown(): int { return 2; }

// ExploreHoldRounds is cfHeaderQuorumHold in rounds: 30s over rounds of 6s to
// 9s, rounded down.
fun ExploreHoldRounds(): int { return 3; }

// ExploreFaults bounds the honest faults in one schedule.
fun ExploreFaults(): int { return 5; }

// ExploreMaxRounds bounds the rounds before a schedule must have written.
fun ExploreMaxRounds(): int { return 16; }

type TipConfig = (rule: TipRule, honest: int, byzantine: int, lag: bool);

type ExplorePeer = (
    honest: bool,
    up: bool,
    conn: int,
    down: int,
    banned: bool
);

spec FilterTipSafety observes eTipWritten, eTipBanned {
    start state Watch {
        on eTipWritten do (value: int) {
            assert value == HonestTip(),
                format("wrote forged filter header {0}", value);
        }

        on eTipBanned do (ban: (peer: int, honest: bool)) {
            assert !ban.honest,
                format("banned honest peer {0}", ban.peer);
        }
    }
}

machine FilterTipExplorer {
    var cfg: TipConfig;
    var peers: seq[ExplorePeer];
    var hold: TipHold;
    var now: int;
    var faults: int;
    var next_conn: int;
    var dropped: set[int];

    start state Init {
        entry (config: TipConfig) {
            var i: int;

            cfg = config;
            faults = ExploreFaults();
            next_conn = 1;
            while (i < cfg.honest + cfg.byzantine) {
                peers += (i, (honest = i < cfg.honest, up = true,
                    conn = next_conn, down = 0, banned = false));
                next_conn = next_conn + 1;
                i = i + 1;
            }
            goto Rounds;
        }
    }

    state Rounds {
        entry {
            var decision: TipDecision;

            while (now < ExploreMaxRounds()) {
                decision = RunRound();
                if (decision.written) {
                    announce eTipWritten, decision.value;
                    goto Done;
                }
                now = now + 1;
            }
            assert false, format("no write after {0} rounds",
                ExploreMaxRounds());
        }
    }

    state Done {}

    // Reconnect gives peer i a new connection.
    fun Reconnect(i: int) {
        peers[i].up = true;
        peers[i].down = 0;
        peers[i].conn = next_conn;
        next_conn = next_conn + 1;
    }

    // Disconnect takes peer i down for down rounds, or redials it within the
    // round when down is zero.
    fun Disconnect(i: int, down: int) {
        peers[i].up = false;
        peers[i].down = down;
        if (down == 0) {
            Reconnect(i);
        }
    }

    // HonestStep chooses what honest peer i does this round.
    fun HonestStep(i: int, replies: map[int, int]): map[int, int] {
        if (!peers[i].up) {
            peers[i].down = peers[i].down - 1;
            if (peers[i].down <= 0) {
                Reconnect(i);
            }
            return replies;
        }
        if (faults > 0 && $) {
            faults = faults - 1;
            Disconnect(i, choose(ExploreMaxDown() + 1));
            return replies;
        }
        if (cfg.lag && faults > 0 && $) {
            faults = faults - 1;
            return replies;
        }
        replies[i] = HonestTip();
        if (faults > 0 && $) {
            // It answers, then misses the follow-up filter query.
            faults = faults - 1;
            dropped += (i);
        }
        return replies;
    }

    // ByzantineStep chooses what byzantine peer i does this round.
    fun ByzantineStep(i: int, replies: map[int, int]): map[int, int] {
        var op: int;

        if (!peers[i].up) {
            if ($) {
                // It connects after we noted who to ask, and answers.
                Reconnect(i);
                replies[i] = ForgedTip();
            }
            return replies;
        }

        op = choose(5);
        if (op == 0) {
            replies[i] = ForgedTip();
            if ($) {
                dropped += (i);
            }
        } else if (op == 1) {
            replies[i] = HonestTip();
        } else if (op == 3) {
            Disconnect(i, 1);
        } else if (op == 4) {
            Disconnect(i, 0);
        }
        return replies;
    }

    // RunRound runs one round and applies its bans.
    fun RunRound(): TipDecision {
        var round: TipRound;
        var replies: map[int, int];
        var decision: TipDecision;
        var i: int;

        dropped = default(set[int]);
        round.asked = Connections();
        while (i < sizeof(peers)) {
            if (!peers[i].banned) {
                if (peers[i].honest) {
                    replies = HonestStep(i, replies);
                } else {
                    replies = ByzantineStep(i, replies);
                }
            }
            i = i + 1;
        }
        round.connected = Connections();
        round.replies = replies;
        round.dropped = dropped;

        decision = DecideTip(cfg.rule, round, hold, now,
            ExploreHoldRounds());
        hold = decision.hold;

        i = 0;
        while (i < sizeof(peers)) {
            if (i in decision.banned) {
                announce eTipBanned, (peer = i, honest = peers[i].honest);
                peers[i].banned = true;
                peers[i].up = false;
            } else if (i in decision.disconnected) {
                if (peers[i].honest) {
                    Disconnect(i, choose(ExploreMaxDown()) + 1);
                } else {
                    Disconnect(i, 1);
                }
            }
            i = i + 1;
        }
        return decision;
    }

    // Connections maps the connections up now to their peers.
    fun Connections(): map[int, int] {
        var conns: map[int, int];
        var i: int;

        while (i < sizeof(peers)) {
            if (peers[i].up && !peers[i].banned) {
                conns[peers[i].conn] = i;
            }
            i = i + 1;
        }
        return conns;
    }
}

machine FilterTipQuorum {
    start state Init {
        entry {
            new FilterTipExplorer((rule = RuleQuorum, honest = 2,
                byzantine = 1, lag = false));
        }
    }
}

machine FilterTipQuorumWide {
    start state Init {
        entry {
            new FilterTipExplorer((rule = RuleQuorum, honest = 3,
                byzantine = 2, lag = false));
        }
    }
}

machine FilterTipAnyReply {
    start state Init {
        entry {
            new FilterTipExplorer((rule = RuleAnyReply, honest = 2,
                byzantine = 1, lag = false));
        }
    }
}

machine FilterTipNoHold {
    start state Init {
        entry {
            new FilterTipExplorer((rule = RuleQuorumNoHold, honest = 2,
                byzantine = 1, lag = false));
        }
    }
}

machine FilterTipForgetDropped {
    start state Init {
        entry {
            new FilterTipExplorer((rule = RuleQuorumForgetDropped,
                honest = 2, byzantine = 1, lag = false));
        }
    }
}

machine FilterTipNoRenew {
    start state Init {
        entry {
            new FilterTipExplorer((rule = RuleQuorumNoRenew, honest = 2,
                byzantine = 1, lag = false));
        }
    }
}

machine FilterTipLag {
    start state Init {
        entry {
            new FilterTipExplorer((rule = RuleQuorum, honest = 2,
                byzantine = 1, lag = true));
        }
    }
}

test tcFilterTipQuorum2v1 [main=FilterTipQuorum]:
    assert FilterTipSafety in { FilterTipQuorum, FilterTipExplorer };

test tcFilterTipQuorum3v2 [main=FilterTipQuorumWide]:
    assert FilterTipSafety in { FilterTipQuorumWide, FilterTipExplorer };

test tcFilterTipAnyReply [main=FilterTipAnyReply]:
    assert FilterTipSafety in { FilterTipAnyReply, FilterTipExplorer };

test tcFilterTipNoHold [main=FilterTipNoHold]:
    assert FilterTipSafety in { FilterTipNoHold, FilterTipExplorer };

test tcFilterTipLag [main=FilterTipLag]:
    assert FilterTipSafety in { FilterTipLag, FilterTipExplorer };

test tcFilterTipForgetDropped [main=FilterTipForgetDropped]:
    assert FilterTipSafety in { FilterTipForgetDropped, FilterTipExplorer };

test tcFilterTipNoRenew [main=FilterTipNoRenew]:
    assert FilterTipSafety in { FilterTipNoRenew, FilterTipExplorer };
