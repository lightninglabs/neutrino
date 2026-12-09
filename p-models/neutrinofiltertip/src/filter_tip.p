// filter_tip.p - the rule that decides when uncheckpointed cfheaders are
// written.
//
// Above the last checkpoint, nothing checks a filter header after it's
// written, so getUncheckpointedCFHeaders writes one only once enough peers
// stand behind it. This file models that decision for one block, as pure
// functions over one round of replies, so the explorer in
// test/filter_tip_explore.p can drive it under every mix of honest and
// byzantine peer behavior.
//
// The functions mirror filter_sync.go:
//
//   * TipQuorum is cfHeaderQuorum: a peer that answered counts, a peer whose
//     connection was up when the round started and is gone when it ends
//     counts, and a connection still up that never answered doesn't. A peer
//     that left keeps counting in later rounds until it answers, is asked
//     again and stays connected, or cfHeaderQuorumHold passes, here a number
//     of rounds. A write clears the peers held.
//   * ResolveTip is resolveCFHeaderMismatches: when the replies disagree,
//     peers that don't answer the follow-up filter query are disconnected
//     without a ban, and they count as having left. If the rest still
//     disagree, the block decides, and the peers that served the other value
//     are banned.
//
// A filter header value is an int: HonestTip is the one that matches the
// block, ForgedTip is any other.

// HonestTip is the filter header the block commits to.
fun HonestTip(): int { return 1; }

// ForgedTip is a filter header no honest peer serves.
fun ForgedTip(): int { return 2; }

// TipRule selects the write rule a configuration runs.
enum TipRule {
    // RuleAnyReply writes whatever the replies agree on, however many there
    // are. It's the rule before the quorum.
    RuleAnyReply,

    // RuleQuorumNoHold applies the quorum per round but forgets the peers
    // that left once the round ends.
    RuleQuorumNoHold,

    // RuleQuorumForgetDropped is the shipped rule, except that the peers
    // mismatch resolution disconnects don't count as having left.
    RuleQuorumForgetDropped,

    // RuleQuorumNoRenew is the shipped rule, except that a peer that leaves
    // again while it still counts keeps the deadline from when it first
    // left.
    RuleQuorumNoRenew,

    // RuleQuorum is the shipped rule: the quorum, with the peers that left
    // held for a bounded number of rounds.
    RuleQuorum
}

// TipRound is what one round saw. A peer is its address, and a connection is
// one session with it: a peer that reconnects comes back on a new connection,
// as it gets a new peer id in production. asked maps each connection up when
// the round started to its peer, connected does the same for the connections
// up when it ended, replies maps each peer that answered to the value it
// served, and dropped holds the peers that won't answer a follow-up filter
// query.
type TipRound = (
    asked: map[int, int],
    connected: map[int, int],
    replies: map[int, int],
    dropped: set[int]
);

// TipHold maps each peer that left during a recent round to the first round
// at which it no longer counts.
type TipHold = map[int, int];

// TipDecision is the outcome of one round.
type TipDecision = (
    written: bool,
    value: int,
    need: int,
    banned: set[int],
    disconnected: set[int],
    hold: TipHold
);

// TipQuorum updates hold with the round run at round now, and returns how many
// agreeing replies the round needs along with the new hold.
fun TipQuorum(hold: TipHold, round: TipRound, now: int,
    hold_rounds: int, renew: bool): (need: int, hold: TipHold) {

    var conn: int;
    var peer: int;
    var expired: seq[int];
    var counted: int;

    foreach (peer in keys(round.replies)) {
        if (peer in hold) {
            hold -= (peer);
        }
    }
    foreach (conn in keys(round.asked)) {
        peer = round.asked[conn];
        if (peer in round.replies) {
            continue;
        }
        if (conn in round.connected) {
            if (peer in hold) {
                hold -= (peer);
            }
            continue;
        }
        if (renew || !(peer in hold) || hold[peer] <= now) {
            hold[peer] = now + hold_rounds;
        }
    }

    counted = sizeof(keys(round.replies));
    foreach (peer in keys(hold)) {
        if (hold[peer] <= now) {
            expired += (sizeof(expired), peer);
            continue;
        }
        counted = counted + 1;
    }
    foreach (peer in expired) {
        hold -= (peer);
    }
    return (need = counted / 2 + 1, hold = hold);
}

// Disagree reports whether the replies hold more than one value.
fun Disagree(replies: map[int, int]): bool {
    var peer: int;
    var first: int;

    foreach (peer in keys(replies)) {
        if (first == 0) {
            first = replies[peer];
        } else if (replies[peer] != first) {
            return true;
        }
    }
    return false;
}

// ResolveTip settles replies that disagree. The peers in dropped that
// answered are disconnected without a ban. If the rest still disagree, the
// peers whose value the block contradicts are banned. It returns the banned
// and disconnected peers and the value the rest agree on, which is zero with
// no replies left.
fun ResolveTip(replies: map[int, int], dropped: set[int]): (
    banned: set[int], disconnected: set[int], value: int, agreeing: int) {

    var banned: set[int];
    var disconnected: set[int];
    var peer: int;
    var value: int;
    var agreeing: int;

    if (Disagree(replies)) {
        foreach (peer in dropped) {
            if (peer in replies) {
                disconnected += (peer);
                replies -= (peer);
            }
        }
    }
    if (Disagree(replies)) {
        foreach (peer in keys(replies)) {
            if (replies[peer] != HonestTip()) {
                banned += (peer);
            }
        }
        foreach (peer in banned) {
            replies -= (peer);
        }
    }
    foreach (peer in keys(replies)) {
        value = replies[peer];
        agreeing = agreeing + 1;
    }
    return (banned = banned, disconnected = disconnected, value = value,
        agreeing = agreeing);
}

// DecideTip runs one round under rule.
fun DecideTip(rule: TipRule, round: TipRound, hold: TipHold, now: int,
    hold_rounds: int): TipDecision {

    var need: int;
    var quorum: (need: int, hold: TipHold);
    var fresh: TipHold;
    var resolved: (banned: set[int], disconnected: set[int], value: int,
        agreeing: int);
    var peer: int;

    need = 1;
    if (rule == RuleQuorumNoHold) {
        quorum = TipQuorum(fresh, round, now, hold_rounds, true);
        need = quorum.need;
    } else if (rule != RuleAnyReply) {
        quorum = TipQuorum(hold, round, now, hold_rounds,
            rule != RuleQuorumNoRenew);
        need = quorum.need;
        hold = quorum.hold;
    }

    resolved = ResolveTip(round.replies, round.dropped);
    if (rule == RuleQuorum || rule == RuleQuorumNoRenew) {
        foreach (peer in resolved.disconnected) {
            hold[peer] = now + hold_rounds;
        }
    }
    if (resolved.agreeing == 0 || resolved.agreeing < need) {
        return (written = false, value = 0, need = need,
            banned = resolved.banned,
            disconnected = resolved.disconnected, hold = hold);
    }

    // A write clears the peers held.
    return (written = true, value = resolved.value, need = need,
        banned = resolved.banned, disconnected = resolved.disconnected,
        hold = fresh);
}
