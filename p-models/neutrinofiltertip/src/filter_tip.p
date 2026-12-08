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
//   * ResolveTip is resolveCFHeaderMismatches: when the replies disagree, the
//     block decides, and the peers that served the other value are banned.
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

    // RuleQuorum is the shipped rule: the quorum, with the peers that left
    // held for a bounded number of rounds.
    RuleQuorum
}

// TipRound is what one round saw. A peer is its address, and a connection is
// one session with it: a peer that reconnects comes back on a new connection,
// as it gets a new peer id in production. asked maps each connection up when
// the round started to its peer, connected does the same for the connections
// up when it ended, and replies maps each peer that answered to the value it
// served.
type TipRound = (
    asked: map[int, int],
    connected: map[int, int],
    replies: map[int, int]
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
    hold: TipHold
);

// TipQuorum updates hold with the round run at round now, and returns how many
// agreeing replies the round needs along with the new hold.
fun TipQuorum(hold: TipHold, round: TipRound, now: int,
    hold_rounds: int): (need: int, hold: TipHold) {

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
        hold[peer] = now + hold_rounds;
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

// ResolveTip bans the peers whose value the block contradicts when the
// replies disagree, and returns the banned peers and the value the rest
// agree on. With no replies, the value is zero.
fun ResolveTip(replies: map[int, int]): (banned: set[int], value: int,
    agreeing: int) {

    var banned: set[int];
    var peer: int;
    var have_honest: bool;
    var value: int;
    var agreeing: int;

    foreach (peer in keys(replies)) {
        if (replies[peer] == HonestTip()) {
            have_honest = true;
        }
    }
    foreach (peer in keys(replies)) {
        if (have_honest && replies[peer] != HonestTip()) {
            banned += (peer);
            continue;
        }
        value = replies[peer];
        agreeing = agreeing + 1;
    }
    return (banned = banned, value = value, agreeing = agreeing);
}

// DecideTip runs one round under rule.
fun DecideTip(rule: TipRule, round: TipRound, hold: TipHold, now: int,
    hold_rounds: int): TipDecision {

    var need: int;
    var quorum: (need: int, hold: TipHold);
    var fresh: TipHold;
    var resolved: (banned: set[int], value: int, agreeing: int);

    need = 1;
    if (rule == RuleQuorumNoHold) {
        quorum = TipQuorum(fresh, round, now, hold_rounds);
        need = quorum.need;
    } else if (rule == RuleQuorum) {
        quorum = TipQuorum(hold, round, now, hold_rounds);
        need = quorum.need;
        hold = quorum.hold;
    }

    resolved = ResolveTip(round.replies);
    if (resolved.agreeing == 0 || resolved.agreeing < need) {
        return (written = false, value = 0, need = need,
            banned = resolved.banned, hold = hold);
    }

    // A write clears the peers held.
    return (written = true, value = resolved.value, need = need,
        banned = resolved.banned, hold = fresh);
}
