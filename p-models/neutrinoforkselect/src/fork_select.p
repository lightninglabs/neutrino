// fork_select.p - how header discovery reads a reply that does not start
// where it asked.
//
// Discovery asks peers for the headers after a start block: the stored tip,
// or an anchor above it that a discovery reply named. A peer answers from the
// first block of the request's locator that is on its own chain. When it
// doesn't have the start, its reply begins somewhere else, and where it
// begins is the only sign that our tip was orphaned or that the start anchor
// is one no honest peer has. This file models the locator, the honest answer
// to it, and the driver's reading of the reply, as pure functions, so the
// explorer in test/fork_select_explore.p can drive them through orphaned
// tips, planted anchors and late replies.
//
// The functions mirror the Go code:
//
//   * BuildLocator is blockManager.headerRequestLocator plus
//     Driver.anchorLocator: the start, the known anchors between the tip and
//     it, then the
//     stored chain.
//   * HonestReply is what btcd and Bitcoin Core send for a getheaders.
//   * ReadReply is Driver.handleUnmatchedAnchor with replyAgainstStore and
//     contradictedAnchor.
//
// A block is a branch and a height. Branch zero is the honest chain every
// honest peer serves. A stored tip can sit on the orphaned branch, and a
// byzantine peer can name an anchor on the bogus branch.

// BranchHonest is the chain honest peers serve.
fun BranchHonest(): int { return 0; }

// BranchOrphan is the branch the node followed before it went offline.
fun BranchOrphan(): int { return 1; }

// BranchBogus is a branch only a byzantine peer names.
fun BranchBogus(): int { return 2; }

type Block = (branch: int, height: int);

// ForkRule selects the design a configuration runs.
enum ForkRule {
    // RuleMaster is faf5718: the locator holds only the start, and a reply
    // that does not start there is dropped while the request is in flight.
    RuleMaster,

    // RuleFullLocatorDrop sends the stored chain's full locator but still
    // drops every unmatched reply. The report showed it isn't enough.
    RuleFullLocatorDrop,

    // RuleNoAnchorLocator reads replies as the fix does, but the locator
    // names only the start and the stored chain, not the anchors between.
    RuleNoAnchorLocator,

    // RuleNoDisputeCheck takes any reply that starts below the start as
    // proof the peer lacks the start, without looking at the header it
    // holds at the start height. It was the first version of the fix.
    RuleNoDisputeCheck,

    // RuleStartOnlyDispute checks only the header at the start height, so
    // a reply that reaches a bogus anchor below the start, but not the
    // start, proves nothing. It was the second version of the fix.
    RuleStartOnlyDispute,

    // RuleFixed is the shipped design.
    RuleFixed
}

// ReplyVerdict is the driver's reading of one reply.
enum ReplyVerdict {
    // VerdictMatch starts at the request's start block.
    VerdictMatch,

    // VerdictFork leaves the stored chain at or below its tip, so the tip is
    // orphaned. The peer goes to the serial path.
    VerdictFork,

    // VerdictDispute holds a different block than a known anchor at its
    // height, so that anchor and every anchor above it are rejected.
    VerdictDispute,

    // VerdictDrop proves nothing. The request stays in flight and times
    // out unless a matching reply follows.
    VerdictDrop
}

// Reply is an honest peer's answer: the headers after prev on the honest
// chain, count of them. A byzantine reply is not a Reply; the explorer
// handles it apart.
type Reply = (prev: int, count: int);

// NodeView is the node's state as the driver sees it: the branch of each
// stored height, and the anchors above the stored tip that have not been
// rejected, by height.
type NodeView = (stored: seq[int], anchors: map[int, int]);

// StoreTip is the stored tip height.
fun StoreTip(view: NodeView): int {
    return sizeof(view.stored) - 1;
}

// DiscoveryStart is where the next discovery request starts: the highest
// anchor, or the stored tip.
fun DiscoveryStart(view: NodeView): Block {
    var h: int;
    var best: int;

    best = -1;
    foreach (h in keys(view.anchors)) {
        if (h > best) {
            best = h;
        }
    }
    if (best >= 0) {
        return (branch = view.anchors[best], height = best);
    }
    best = StoreTip(view);
    return (branch = view.stored[best], height = best);
}

// BuildLocator returns the locator of a discovery request from start.
fun BuildLocator(rule: ForkRule, view: NodeView, origin: Block): seq[Block] {
    var locator: seq[Block];
    var h: int;

    locator += (0, origin);
    if (rule == RuleMaster) {
        return locator;
    }
    if (rule != RuleFullLocatorDrop && rule != RuleNoAnchorLocator) {
        h = origin.height - 1;
        while (h > StoreTip(view)) {
            if (h in view.anchors) {
                locator += (sizeof(locator),
                    (branch = view.anchors[h], height = h));
            }
            h = h - 1;
        }
    }
    h = StoreTip(view);
    while (h >= 0) {
        if (h < origin.height) {
            locator += (sizeof(locator),
                (branch = view.stored[h], height = h));
        }
        h = h - 1;
    }
    return locator;
}

// HonestReply is an honest peer's answer to locator: the headers after the
// first locator block on the honest chain, or after genesis when there is
// none, up to cap of them and no further than the peer's tip.
fun HonestReply(locator: seq[Block], tip: int, cap: int): Reply {
    var block: Block;
    var prev: int;
    var count: int;

    prev = 0;
    foreach (block in locator) {
        if (block.branch == BranchHonest() && block.height <= tip) {
            prev = block.height;
            break;
        }
    }
    count = tip - prev;
    if (count > cap) {
        count = cap;
    }
    return (prev = prev, count = count);
}

// knownHonest reports whether the honest block at height is one the node
// holds: stored, or an anchor not yet rejected.
fun knownHonest(view: NodeView, height: int): bool {
    if (height <= StoreTip(view)) {
        return view.stored[height] == BranchHonest();
    }
    return height in view.anchors &&
        view.anchors[height] == BranchHonest();
}

// Verdict is a reading and, for a dispute, the height of the lowest anchor the
// reply contradicts.
type Verdict = (verdict: ReplyVerdict, height: int);

// ReadReply is the driver's reading of an honest reply to a request that
// started at origin. Under the two dropping rules any reply that does not
// match is dropped.
fun ReadReply(rule: ForkRule, view: NodeView, origin: Block,
    reply: Reply): Verdict {

    var h: int;
    var last: int;

    if (reply.count == 0) {
        return (verdict = VerdictDrop, height = 0);
    }
    if (reply.prev == origin.height && origin.branch == BranchHonest()) {
        return (verdict = VerdictMatch, height = 0);
    }
    if (rule == RuleMaster || rule == RuleFullLocatorDrop) {
        return (verdict = VerdictDrop, height = 0);
    }

    // replyAgainstStore: the reply must build on a block we hold.
    if (!knownHonest(view, reply.prev)) {
        return (verdict = VerdictDrop, height = 0);
    }
    last = reply.prev + reply.count;
    h = reply.prev + 1;
    while (h <= last && h <= StoreTip(view)) {
        if (view.stored[h] != BranchHonest()) {
            return (verdict = VerdictFork, height = 0);
        }
        h = h + 1;
    }
    if (rule == RuleNoDisputeCheck) {
        if (reply.prev < origin.height) {
            return (verdict = VerdictDispute, height = origin.height);
        }
        return (verdict = VerdictDrop, height = 0);
    }
    if (rule == RuleStartOnlyDispute || rule == RuleNoAnchorLocator) {
        if (reply.prev < origin.height && origin.height <= last &&
            origin.branch != BranchHonest()) {

            return (verdict = VerdictDispute, height = origin.height);
        }
        return (verdict = VerdictDrop, height = 0);
    }

    // contradictedAnchor: the lowest known anchor the reply holds a
    // different block at. The reply is honest, so that is any anchor in
    // its span that is not honest.
    h = reply.prev + 1;
    while (h <= last) {
        if (h in view.anchors && view.anchors[h] != BranchHonest()) {
            return (verdict = VerdictDispute, height = h);
        }
        h = h + 1;
    }
    return (verdict = VerdictDrop, height = 0);
}
