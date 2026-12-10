----------------------------- MODULE ForkSelect -----------------------------
(***************************************************************************)
(* ForkSelect models how neutrino's header sync reads a discovery or range *)
(* reply that does not start at the request's start hash.                  *)
(*                                                                         *)
(* It follows the P model in p-models/neutrinoforkselect, but runs the     *)
(* peers and the driver as concurrent processes over FIFO channels, so     *)
(* TLC can exhaust the interleavings of late replies, reorgs, commits,     *)
(* timeouts and byzantine plants for a small chain.                        *)
(*                                                                         *)
(* A block is a branch and a height.  Branch H is the honest chain every   *)
(* honest peer serves.  The stored tip can start on the orphaned branch O, *)
(* and a byzantine peer can name anchors on the bogus branch B.  The       *)
(* model mirrors these Go functions:                                       *)
(*                                                                         *)
(*   Locator        headerRequestLocator plus Driver.anchorLocator.        *)
(*   HonestReply    what btcd and Bitcoin Core send for a getheaders.      *)
(*   Known          Driver.knownHeight.                                    *)
(*   Forks          Driver.replyAgainstStore.                              *)
(*   Contradicted   Driver.contradictedAnchor.                             *)
(*   RejectFrom     Driver.rejectAnchorsFrom with Session.discardInvalidated.*)
(*   ChainStore     Driver.handleReorgCommitted and Driver.rewindTo.       *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    \* Rule picks the design under check.  "Fixed" is the shipped one.
    Rule,
    \* N is the honest chain's tip, which every honest peer serves.
    N,
    \* Cap is the most headers a reply carries.  Production's is 2,000.
    Cap,
    \* Fork is the last height the orphaned branch shares with the honest
    \* chain, and OrphanTip is the tip of the orphaned branch.
    Fork, OrphanTip,
    \* StartTips are the stored tips the check starts from: Fork starts on
    \* the honest chain, and a height above it on the orphaned branch.
    StartTips,
    \* OrphanAnchors are anchors on the orphaned branch above the stored
    \* tip, as a node has when its peers move while it is mid-sync.
    OrphanAnchors,
    \* Checkpoints are trusted honest anchors at or below the fork.
    Checkpoints,
    \* MaxPlants bounds the bogus anchors the byzantine peers name.
    MaxPlants,
    \* HPeers and BPeers are the honest and byzantine peers.
    HPeers, BPeers,
    \* Ranges lets the driver lease ranges as well as send discovery.
    Ranges,
    \* LocDense is the number of entries after the first that the stored
    \* locator takes one block apart before it starts doubling.  The Go
    \* store's is 10.
    LocDense,
    \* MaxLocAnchors caps the anchors a locator names.  Go's is 8.
    MaxLocAnchors,
    \* MaxInFlight bounds the messages to and from one peer.
    MaxInFlight,
    \* ByzOnOrphan lets a byzantine peer plant an anchor that extends the
    \* orphaned stored tip, as a peer still on that branch can.
    ByzOnOrphan,
    \* DispatchWhileStale lets the driver send a peer a new request while
    \* the late reply to a request it marked stale is still on the wire, as
    \* Go does.  The session keeps one stale request per peer.
    DispatchWhileStale

Rules == {"Fixed", "Master", "FullLocatorDrop", "NoAnchorLocator",
          "NoDisputeCheck", "StartOnlyDispute", "AllAnchorLocator",
          "NoStaleOnReject", "NoStopCascade", "NoReorgRewind"}

ASSUME Rule \in Rules
ASSUME Fork <= OrphanTip /\ OrphanTip < N /\ Cap >= 1
ASSUME \A h \in Checkpoints : h <= Fork
ASSUME \A h \in OrphanAnchors : h > OrphanTip
ASSUME StartTips \subseteq Fork..OrphanTip

H == 0
O == 1
B == 2
NONE == -1

Peers == HPeers \cup BPeers

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Min2(a, b) == IF a < b THEN a ELSE b

MaxH == Max({N, OrphanTip} \cup OrphanAnchors)
Heights == 0..MaxH

Blk(br, h) == [br |-> br, h |-> h]
NoBlk == Blk(NONE, 0)

\* NoReq marks a peer without a tracked request.  A request records its
\* kind, start block, stop height and stop block, and the honest answer to
\* its locator, which is a pure function of the locator since the honest
\* chain never changes.
NoReq == [kind |-> "none", st |-> NoBlk, stop |-> 0, sb |-> NoBlk,
          hp |-> 0, hc |-> 0]

RECURSIVE Desc(_)
Desc(S) == IF S = {} THEN <<>> ELSE <<Max(S)>> \o Desc(S \ {Max(S)})

\* LocSteps returns the heights of the stored locator after its first
\* entry, as blockLocatorFromHash builds them: one apart for the first
\* LocDense, then doubling, down to genesis.
RECURSIVE LocSteps(_, _, _)
LocSteps(h, dec, len) ==
    IF h = 0 THEN <<>>
    ELSE LET d2 == IF len > LocDense THEN dec * 2 ELSE dec
             nh == IF d2 > h THEN 0 ELSE h - d2
         IN <<nh>> \o LocSteps(nh, d2, len + 1)

RECURSIVE FirstHonest(_)
FirstHonest(loc) ==
    IF loc = <<>> THEN 0
    ELSE IF Head(loc).br = H /\ Head(loc).h <= N THEN Head(loc).h
    ELSE FirstHonest(Tail(loc))

(* --algorithm ForkSelect
variables
    \* tip is the stored tip height, and st the branch of each stored
    \* height.  Heights above the tip read H and mean nothing.
    tip \in StartTips,
    st = [h \in Heights |-> IF h > Fork /\ h <= tip THEN O ELSE H],
    \* anc is the branch of each untrusted anchor above the tip that has
    \* not been rejected, or NONE.
    anc = [h \in Heights |->
              IF h \in OrphanAnchors /\ tip > Fork THEN O ELSE NONE],
    \* req is each peer's tracked request.
    req = [x \in Peers |-> NoReq],
    \* toPeer and toDrv are the FIFO connections to and from each peer.
    toPeer = [x \in Peers |-> <<>>],
    toDrv = [x \in Peers |-> <<>>],
    \* stale is set for a peer whose request was dropped and marked stale,
    \* so its late reply is absorbed rather than read against the tip.
    stale = [x \in Peers |-> FALSE],
    \* pend holds the fork replies the serial path has yet to judge.
    pend = {},
    plants = 0,
    \* punished, rejHonest and badFork record the safety violations.
    punished = {},
    rejHonest = FALSE,
    badFork = FALSE;

define
    Synced == tip = N /\ \A h \in 0..N : st[h] = H

    TipBlk == Blk(st[tip], tip)

    AnchorsAbove == {h \in Heights : h > tip /\ anc[h] # NONE}

    AncBlk(h) == Blk(anc[h], h)

    \* DiscoveryStart is the highest anchor, or the stored tip.
    DiscoveryStart ==
        IF AnchorsAbove = {} THEN TipBlk ELSE AncBlk(Max(AnchorsAbove))

    \* LocAnchors is the anchor part of the locator from start, as
    \* anchorLocator builds it: anchors strictly between the tip and the
    \* start, newest first, at most MaxLocAnchors.  AllAnchorLocator also
    \* names the anchors at or below the tip, the checkpoints among them.
    LocAnchorHeights(start) ==
        CASE Rule \in {"Master", "FullLocatorDrop", "NoAnchorLocator"} -> {}
          [] Rule = "AllAnchorLocator" ->
                {h \in Heights : h < start.h /\
                    (h \in Checkpoints \/ (h > tip /\ anc[h] # NONE))}
          [] OTHER -> {h \in Heights : h > tip /\ h < start.h /\ anc[h] # NONE}

    LocBlk(h) == IF h > tip THEN AncBlk(h) ELSE Blk(H, h)

    LocAnchors(start) ==
        LET hs == Desc(LocAnchorHeights(start))
            cut == SubSeq(hs, 1, Min2(Len(hs), MaxLocAnchors))
        IN [i \in 1..Len(cut) |-> LocBlk(cut[i])]

    \* LocStored is the stored chain's locator with the start left out, as
    \* headerRequestLocator appends it.
    LocStored(start) ==
        IF Rule = "Master" THEN <<>>
        ELSE LET hs == <<tip>> \o LocSteps(tip, 1, 1)
                 bs == [i \in 1..Len(hs) |-> Blk(st[hs[i]], hs[i])]
             IN SelectSeq(bs, LAMBDA b : b # start)

    Locator(start) == <<start>> \o LocAnchors(start) \o LocStored(start)

    \* MkReq builds a request and the honest peer's answer to its locator:
    \* the headers after the first locator block on the honest chain, or
    \* after genesis, up to Cap of them.
    MkReq(kind, start, stop, sb) ==
        LET prev == FirstHonest(Locator(start))
        IN [kind |-> kind, st |-> start, stop |-> stop, sb |-> sb,
            hp |-> prev, hc |-> Min2(Cap, N - prev)]

    DiscReq ==
        LET s == DiscoveryStart IN MkReq("D", s, Min2(s.h + Cap, N), NoBlk)

    \* NextAbove is the lowest anchor above height lo.
    NextAbove(lo) == Min({h \in AnchorsAbove : h > lo})

    RangeReqs ==
        IF ~Ranges THEN {}
        ELSE {MkReq("R", IF lo = tip THEN TipBlk ELSE AncBlk(lo),
                     NextAbove(lo), AncBlk(NextAbove(lo))) :
                lo \in {lo \in {tip} \cup AnchorsAbove :
                    \E h \in AnchorsAbove : h > lo /\ h - lo <= Cap /\
                        h = NextAbove(lo)}}

    InFlight(p) == Len(toPeer[p]) + Len(toDrv[p])

    \* Answering holds while the peer's answer to its tracked request is
    \* still on the wire.
    Answering(p) ==
        \/ \E i \in DOMAIN toPeer[p] : toPeer[p][i] = req[p]
        \/ \E i \in DOMAIN toDrv[p] : toDrv[p][i].rq = req[p]

    \* Known is knownHeight: a stored block, or an anchor not rejected.
    Known(b) ==
        \/ b.h <= tip /\ st[b.h] = b.br
        \/ b.h > tip /\ anc[b.h] = b.br
        \/ b.h \in Checkpoints /\ b.br = H

    \* Forks is replyAgainstStore for honest headers after prev: one of
    \* them at or below the tip differs from the stored header.
    Forks(prev, cnt) == \E h \in (prev + 1)..Min2(prev + cnt, tip) : st[h] # H

    \* Contradicted is contradictedAnchor for honest headers after prev:
    \* the heights above the tip whose anchor holds another block.
    Contradicted(prev, cnt) ==
        {h \in (prev + 1)..(prev + cnt) :
            h > tip /\ anc[h] # NONE /\ anc[h] # H}

    \* Verdict reads an honest reply that does not start at the start of
    \* the request r, under each rule.
    Verdict(r, pb, cnt) ==
        LET last == pb.h + cnt
            con == Contradicted(pb.h, cnt)
        IN
        CASE Rule \in {"Master", "FullLocatorDrop"} -> [v |-> "drop", h |-> 0]
          [] cnt = 0 \/ ~Known(pb) -> [v |-> "drop", h |-> 0]
          [] Forks(pb.h, cnt) -> [v |-> "fork", h |-> 0]
          [] Rule = "NoDisputeCheck" ->
                IF pb.h < r.st.h THEN [v |-> "dispute", h |-> r.st.h]
                ELSE [v |-> "drop", h |-> 0]
          [] Rule \in {"StartOnlyDispute", "NoAnchorLocator"} ->
                IF pb.h < r.st.h /\ r.st.h <= last /\ r.st.br # H
                THEN [v |-> "dispute", h |-> r.st.h]
                ELSE [v |-> "drop", h |-> 0]
          [] con # {} -> [v |-> "dispute", h |-> Min(con)]
          [] OTHER -> [v |-> "drop", h |-> 0]

    \* RejectFrom is rejectAnchorsFrom: the anchor at h and every anchor
    \* above it.  Requests that start at a rejected anchor, and ranges that
    \* stop at one, are dropped and marked stale by discardInvalidated.
    Rejected(a, h) == {x \in Heights : x >= h /\ a[x] # NONE}

    Discarded(r, a, R) ==
        /\ r # NoReq
        /\ \/ r.st.h \in R /\ r.st.h > tip /\ r.st.br = a[r.st.h]
           \/ r.kind = "R" /\ r.stop \in R

    \* StopRejects is what a contradicted range stop rejects: the stop and
    \* every anchor above it, as rejectAnchorAndAbove does, or under
    \* NoStopCascade the stop alone, as RejectAnchor does.
    StopRejects(a, h) ==
        IF Rule = "NoStopCascade" THEN {h} ELSE Rejected(a, h)

    \* ForkHeight is the highest height up to which the stored chain is
    \* honest: the fork point a reorg onto the honest chain rewinds to.
    ForkHeight ==
        Max({h \in 0..tip : \A k \in 0..h : st[k] = H})

    StaleOnDiscard(r) == Rule # "NoStaleOnReject" \/ r.kind = "R"

    \* Commit moves the stored tip up to x along the honest chain, and
    \* drops the requests the commit made obsolete: discovery whose stop it
    \* reached (PruneAnchorsAtOrBefore), and ranges that start below it,
    \* which go stale.
    CanCommit ==
        /\ st[tip] = H
        /\ AnchorsAbove # {}
        /\ anc[Min(AnchorsAbove)] = H

    \* Invariants and properties.
    NoHonestPunished == punished \cap HPeers = {}
    NoHonestAnchorRejected == ~rejHonest
    ForkOnlyOffHonest == ~badFork
    Bounded == \A p \in Peers : InFlight(p) <= MaxInFlight
end define;

macro Punish(p) begin
    punished := punished \cup {p};
end macro;

\* An honest peer answers each request with the honest headers after the
\* first block of its locator on the honest chain.
fair process HonestPeer \in HPeers
begin
HLoop:
    while TRUE do
        await toPeer[self] # <<>>;
        toDrv[self] := Append(toDrv[self],
            [rq |-> Head(toPeer[self]),
             pb |-> Blk(H, Head(toPeer[self]).hp),
             cnt |-> Head(toPeer[self]).hc,
             plant |-> FALSE]);
        toPeer[self] := Tail(toPeer[self]);
    end while;
end process;

\* A byzantine peer stays silent, answers honestly, or, from a discovery
\* start, names a bogus anchor Cap blocks up in a well formed reply.
process ByzPeer \in BPeers
begin
BLoop:
    while TRUE do
        await toPeer[self] # <<>>;
        with r = Head(toPeer[self]) do
            either
                \* Silence.
                skip;
            or
                toDrv[self] := Append(toDrv[self],
                    [rq |-> r, pb |-> Blk(H, r.hp), cnt |-> r.hc,
                     plant |-> FALSE]);
            or
                await r.kind = "D" /\ plants < MaxPlants /\
                      r.st.h + Cap < N /\ r.st.h + Cap > tip /\
                      anc[r.st.h + Cap] = NONE /\
                      (ByzOnOrphan \/ r.st.br # O);
                plants := plants + 1;
                toDrv[self] := Append(toDrv[self],
                    [rq |-> r, pb |-> r.st, cnt |-> Cap, plant |-> TRUE]);
            end either;
        end with;
        toPeer[self] := Tail(toPeer[self]);
    end while;
end process;

\* The driver's handling of one peer: it sends the peer a request when the
\* peer has none, and reads each reply the peer sends.  One process per peer
\* makes the driver's choice of which reply to read fair.
fair process Driver \in {100 + x : x \in Peers}
variables dp = self - 100;
begin
DLoop:
    while TRUE do
        either
            \* Dispatch.
            await req[dp] = NoReq /\ ~Synced /\ InFlight(dp) < MaxInFlight /\
                  (DispatchWhileStale \/ ~stale[dp] \/ InFlight(dp) = 0);
            with r \in (IF DiscoveryStart.h < N THEN {DiscReq} ELSE {})
                       \cup RangeReqs do
                req[dp] := r;
                toPeer[dp] := Append(toPeer[dp], r);
            end with;
        or
            \* Read a reply.
            await toDrv[dp] # <<>>;
            with rp = Head(toDrv[dp]), r = req[dp] do
                toDrv[dp] := Tail(toDrv[dp]);
                if r = NoReq then
                    \* Nothing tracked: a stale reply is absorbed, and any
                    \* other goes to the tip path, which drops the peer
                    \* when the headers do not connect to the store.
                    if stale[dp] then
                        stale[dp] := FALSE;
                    elsif ~rp.plant /\
                          ~(rp.pb.h <= tip /\ st[rp.pb.h] = rp.pb.br) then
                        Punish(dp);
                    end if;
                elsif rp.pb = r.st then
                    \* The reply starts at the start: a match.
                    if rp.plant then
                        req[dp] := NoReq;
                        if anc[rp.pb.h + Cap] = NONE /\ rp.pb.h + Cap > tip then
                            anc[rp.pb.h + Cap] := B;
                        end if;
                    elsif r.kind = "D" then
                        \* A discovery match names the anchor at its last
                        \* header.  A conflicting untrusted anchor there is
                        \* rejected and the span discovered again, which
                        \* the honest answer then fills.
                        req[dp] := NoReq;
                        if rp.cnt > 0 /\ rp.pb.h + rp.cnt > tip /\
                           anc[rp.pb.h + rp.cnt] # H then
                            anc[rp.pb.h + rp.cnt] := H;
                        end if;
                    elsif r.sb.br # H /\ r.stop > tip /\
                          anc[r.stop] = r.sb.br then
                        \* A range whose stop anchor the honest headers
                        \* contradict: the anchor is rejected, and the peer
                        \* is blocked, not punished.
                        \* The shipped rejectAnchorAndAbove drops the
                        \* anchors above it too; NoStopCascade does not.
                        with RS = StopRejects(anc, r.stop),
                             D = {x \in Peers \ {dp} :
                                    Discarded(req[x], anc, RS)} do
                            stale := [x \in Peers |->
                                IF x \in D /\ StaleOnDiscard(req[x])
                                THEN TRUE ELSE stale[x]];
                            req := [x \in Peers |->
                                IF x = dp \/ x \in D THEN NoReq ELSE req[x]];
                            anc := [x \in DOMAIN anc |->
                                IF x \in RS THEN NONE ELSE anc[x]];
                        end with;
                    else
                        req[dp] := NoReq;
                    end if;
                elsif rp.plant then
                    \* A late bogus reply.  The model's byzantine peer does
                    \* not craft contradictions, so it is ignored.
                    skip;
                else
                    with vd = Verdict(r, rp.pb, rp.cnt) do
                        if vd.v = "fork" then
                            \* The serial path judges the fork.
                            if st[tip] = H then
                                badFork := TRUE;
                            end if;
                            req[dp] := NoReq;
                            pend := pend \cup {[peer |-> dp, prev |-> rp.pb.h,
                                                cnt |-> rp.cnt]};
                        elsif vd.v = "dispute" then
                            with R = Rejected(anc, vd.h),
                                 D = {x \in Peers \ {dp} :
                                        Discarded(req[x], anc, R)} do
                                rejHonest := rejHonest \/
                                    \E x \in R : anc[x] = H;
                                stale := [x \in Peers |->
                                    IF x \in D /\ StaleOnDiscard(req[x])
                                    THEN TRUE ELSE stale[x]];
                                req := [x \in Peers |->
                                    IF x = dp \/ x \in D THEN NoReq
                                    ELSE req[x]];
                                anc := [x \in Heights |->
                                    IF x \in R THEN NONE ELSE anc[x]];
                            end with;
                        end if;
                        \* A drop leaves the request tracked.
                    end with;
                end if;
            end with;
        end either;
    end while;
end process;

\* A request whose answer is no longer on the wire times out.  For an
\* honest peer that means its answer was read and dropped, and the timeout
\* punishes an honest peer.  A byzantine peer can always be slow.
process Timer \in {200 + x : x \in Peers}
variables tp = self - 200;
begin
TLoop:
    while TRUE do
        await req[tp] # NoReq /\ (tp \in BPeers \/ ~Answering(tp));
        \* Only a range timeout marks the request stale.
        Punish(tp);
        stale[tp] := stale[tp] \/ req[tp].kind = "R";
        req[tp] := NoReq;
    end while;
end process;

\* The chain store commits staged ranges in order and judges the fork
\* replies the serial path hands it.
fair process ChainStore = 0
begin
CLoop:
    while TRUE do
        either
            \* Commit up to the lowest anchor, dropping the requests the
            \* commit made obsolete: discovery whose stop it reached
            \* (PruneAnchorsAtOrBefore), without a stale mark, and ranges
            \* that start below it, which go stale.
            await CanCommit;
            with x = Min(AnchorsAbove),
                 DD = {y \in Peers : req[y].kind = "D" /\ req[y].stop <= x},
                 DR = {y \in Peers : req[y].kind = "R" /\ req[y].st.h < x} do
                stale := [y \in Peers |-> IF y \in DR THEN TRUE ELSE stale[y]];
                req := [y \in Peers |-> IF y \in DD \cup DR THEN NoReq
                                        ELSE req[y]];
                st := [h \in Heights |-> IF h > tip /\ h <= x THEN H ELSE st[h]];
                anc := [h \in Heights |-> IF h <= x THEN NONE ELSE anc[h]];
                tip := x;
            end with;
        or
            await pend # {};
            with f \in pend do
                pend := pend \ {f};
                if f.prev + f.cnt > tip then
                    \* The branch has more work: reorg onto it.  The
                    \* shipped driver first rewinds to the fork (rewindTo):
                    \* rewindCommittedTip deletes every anchor above it and
                    \* makes every range that stops above it stale, and
                    \* DropRequestsAbove marks each discovery and range
                    \* request that starts above the fork stale, so its
                    \* late answer is absorbed.  Ranges that start below
                    \* the new tip go stale when it advances.  Under
                    \* NoReorgRewind, discovery requests from the replaced
                    \* tip are dropped without a stale mark
                    \* (DropAnchorsFrom), anchors above the new tip
                    \* survive, and only ranges that start below the new
                    \* tip go stale.
                    with e = f.prev + f.cnt,
                         fh = ForkHeight,
                         DS = IF Rule = "NoReorgRewind" THEN {}
                              ELSE {y \in Peers : req[y].kind \in {"D", "R"}
                                                  /\ req[y].st.h > fh},
                         DD = IF Rule = "NoReorgRewind"
                              THEN {y \in Peers : req[y].kind = "D" /\
                                                  req[y].st = TipBlk}
                              ELSE {},
                         DR = {y \in Peers : req[y].kind = "R" /\
                                (req[y].st.h < e \/
                                 (Rule # "NoReorgRewind" /\
                                  req[y].stop > fh))} do
                        stale := [y \in Peers |->
                            IF y \in DR \cup DS THEN TRUE ELSE stale[y]];
                        req := [y \in Peers |->
                            IF y \in DD \cup DR \cup DS THEN NoReq
                            ELSE req[y]];
                        st := [h \in Heights |-> IF h <= e THEN H ELSE st[h]];
                        anc := [h \in Heights |->
                            IF h <= e \/ (Rule # "NoReorgRewind" /\ h > fh)
                            THEN NONE ELSE anc[h]];
                        tip := e;
                    end with;
                elsif f.prev + f.cnt < tip /\
                      \E h \in (f.prev + 1)..(f.prev + f.cnt) : st[h] # H then
                    \* Less work than the stored branch: the serial path
                    \* disconnects the sender.
                    Punish(f.peer);
                end if;
                \* Known headers, or a tie, change nothing.
            end with;
        end either;
    end while;
end process;

end algorithm; *)

\* BEGIN TRANSLATION
VARIABLES tip, st, anc, req, toPeer, toDrv, stale, pend, plants, punished, 
          rejHonest, badFork

(* define statement *)
Synced == tip = N /\ \A h \in 0..N : st[h] = H

TipBlk == Blk(st[tip], tip)

AnchorsAbove == {h \in Heights : h > tip /\ anc[h] # NONE}

AncBlk(h) == Blk(anc[h], h)


DiscoveryStart ==
    IF AnchorsAbove = {} THEN TipBlk ELSE AncBlk(Max(AnchorsAbove))





LocAnchorHeights(start) ==
    CASE Rule \in {"Master", "FullLocatorDrop", "NoAnchorLocator"} -> {}
      [] Rule = "AllAnchorLocator" ->
            {h \in Heights : h < start.h /\
                (h \in Checkpoints \/ (h > tip /\ anc[h] # NONE))}
      [] OTHER -> {h \in Heights : h > tip /\ h < start.h /\ anc[h] # NONE}

LocBlk(h) == IF h > tip THEN AncBlk(h) ELSE Blk(H, h)

LocAnchors(start) ==
    LET hs == Desc(LocAnchorHeights(start))
        cut == SubSeq(hs, 1, Min2(Len(hs), MaxLocAnchors))
    IN [i \in 1..Len(cut) |-> LocBlk(cut[i])]



LocStored(start) ==
    IF Rule = "Master" THEN <<>>
    ELSE LET hs == <<tip>> \o LocSteps(tip, 1, 1)
             bs == [i \in 1..Len(hs) |-> Blk(st[hs[i]], hs[i])]
         IN SelectSeq(bs, LAMBDA b : b # start)

Locator(start) == <<start>> \o LocAnchors(start) \o LocStored(start)




MkReq(kind, start, stop, sb) ==
    LET prev == FirstHonest(Locator(start))
    IN [kind |-> kind, st |-> start, stop |-> stop, sb |-> sb,
        hp |-> prev, hc |-> Min2(Cap, N - prev)]

DiscReq ==
    LET s == DiscoveryStart IN MkReq("D", s, Min2(s.h + Cap, N), NoBlk)


NextAbove(lo) == Min({h \in AnchorsAbove : h > lo})

RangeReqs ==
    IF ~Ranges THEN {}
    ELSE {MkReq("R", IF lo = tip THEN TipBlk ELSE AncBlk(lo),
                 NextAbove(lo), AncBlk(NextAbove(lo))) :
            lo \in {lo \in {tip} \cup AnchorsAbove :
                \E h \in AnchorsAbove : h > lo /\ h - lo <= Cap /\
                    h = NextAbove(lo)}}

InFlight(p) == Len(toPeer[p]) + Len(toDrv[p])



Answering(p) ==
    \/ \E i \in DOMAIN toPeer[p] : toPeer[p][i] = req[p]
    \/ \E i \in DOMAIN toDrv[p] : toDrv[p][i].rq = req[p]


Known(b) ==
    \/ b.h <= tip /\ st[b.h] = b.br
    \/ b.h > tip /\ anc[b.h] = b.br
    \/ b.h \in Checkpoints /\ b.br = H



Forks(prev, cnt) == \E h \in (prev + 1)..Min2(prev + cnt, tip) : st[h] # H



Contradicted(prev, cnt) ==
    {h \in (prev + 1)..(prev + cnt) :
        h > tip /\ anc[h] # NONE /\ anc[h] # H}



Verdict(r, pb, cnt) ==
    LET last == pb.h + cnt
        con == Contradicted(pb.h, cnt)
    IN
    CASE Rule \in {"Master", "FullLocatorDrop"} -> [v |-> "drop", h |-> 0]
      [] cnt = 0 \/ ~Known(pb) -> [v |-> "drop", h |-> 0]
      [] Forks(pb.h, cnt) -> [v |-> "fork", h |-> 0]
      [] Rule = "NoDisputeCheck" ->
            IF pb.h < r.st.h THEN [v |-> "dispute", h |-> r.st.h]
            ELSE [v |-> "drop", h |-> 0]
      [] Rule \in {"StartOnlyDispute", "NoAnchorLocator"} ->
            IF pb.h < r.st.h /\ r.st.h <= last /\ r.st.br # H
            THEN [v |-> "dispute", h |-> r.st.h]
            ELSE [v |-> "drop", h |-> 0]
      [] con # {} -> [v |-> "dispute", h |-> Min(con)]
      [] OTHER -> [v |-> "drop", h |-> 0]




Rejected(a, h) == {x \in Heights : x >= h /\ a[x] # NONE}

Discarded(r, a, R) ==
    /\ r # NoReq
    /\ \/ r.st.h \in R /\ r.st.h > tip /\ r.st.br = a[r.st.h]
       \/ r.kind = "R" /\ r.stop \in R




StopRejects(a, h) ==
    IF Rule = "NoStopCascade" THEN {h} ELSE Rejected(a, h)



ForkHeight ==
    Max({h \in 0..tip : \A k \in 0..h : st[k] = H})

StaleOnDiscard(r) == Rule # "NoStaleOnReject" \/ r.kind = "R"





CanCommit ==
    /\ st[tip] = H
    /\ AnchorsAbove # {}
    /\ anc[Min(AnchorsAbove)] = H


NoHonestPunished == punished \cap HPeers = {}
NoHonestAnchorRejected == ~rejHonest
ForkOnlyOffHonest == ~badFork
Bounded == \A p \in Peers : InFlight(p) <= MaxInFlight

VARIABLES dp, tp

vars == << tip, st, anc, req, toPeer, toDrv, stale, pend, plants, punished, 
           rejHonest, badFork, dp, tp >>

ProcSet == (HPeers) \cup (BPeers) \cup ({100 + x : x \in Peers}) \cup ({200 + x : x \in Peers}) \cup {0}

Init == (* Global variables *)
        /\ tip \in StartTips
        /\ st = [h \in Heights |-> IF h > Fork /\ h <= tip THEN O ELSE H]
        /\ anc = [h \in Heights |->
                     IF h \in OrphanAnchors /\ tip > Fork THEN O ELSE NONE]
        /\ req = [x \in Peers |-> NoReq]
        /\ toPeer = [x \in Peers |-> <<>>]
        /\ toDrv = [x \in Peers |-> <<>>]
        /\ stale = [x \in Peers |-> FALSE]
        /\ pend = {}
        /\ plants = 0
        /\ punished = {}
        /\ rejHonest = FALSE
        /\ badFork = FALSE
        (* Process Driver *)
        /\ dp = [self \in {100 + x : x \in Peers} |-> self - 100]
        (* Process Timer *)
        /\ tp = [self \in {200 + x : x \in Peers} |-> self - 200]

HonestPeer(self) == /\ toPeer[self] # <<>>
                    /\ toDrv' = [toDrv EXCEPT ![self] =            Append(toDrv[self],
                                                        [rq |-> Head(toPeer[self]),
                                                         pb |-> Blk(H, Head(toPeer[self]).hp),
                                                         cnt |-> Head(toPeer[self]).hc,
                                                         plant |-> FALSE])]
                    /\ toPeer' = [toPeer EXCEPT ![self] = Tail(toPeer[self])]
                    /\ UNCHANGED << tip, st, anc, req, stale, pend, plants, 
                                    punished, rejHonest, badFork, dp, tp >>

ByzPeer(self) == /\ toPeer[self] # <<>>
                 /\ LET r == Head(toPeer[self]) IN
                      \/ /\ TRUE
                         /\ UNCHANGED <<toDrv, plants>>
                      \/ /\ toDrv' = [toDrv EXCEPT ![self] =            Append(toDrv[self],
                                                             [rq |-> r, pb |-> Blk(H, r.hp), cnt |-> r.hc,
                                                              plant |-> FALSE])]
                         /\ UNCHANGED plants
                      \/ /\ r.kind = "D" /\ plants < MaxPlants /\
                            r.st.h + Cap < N /\ r.st.h + Cap > tip /\
                            anc[r.st.h + Cap] = NONE /\
                            (ByzOnOrphan \/ r.st.br # O)
                         /\ plants' = plants + 1
                         /\ toDrv' = [toDrv EXCEPT ![self] =            Append(toDrv[self],
                                                             [rq |-> r, pb |-> r.st, cnt |-> Cap, plant |-> TRUE])]
                 /\ toPeer' = [toPeer EXCEPT ![self] = Tail(toPeer[self])]
                 /\ UNCHANGED << tip, st, anc, req, stale, pend, punished, 
                                 rejHonest, badFork, dp, tp >>

Driver(self) == /\ \/ /\ req[dp[self]] = NoReq /\ ~Synced /\ InFlight(dp[self]) < MaxInFlight /\
                         (DispatchWhileStale \/ ~stale[dp[self]] \/ InFlight(dp[self]) = 0)
                      /\ \E r \in (IF DiscoveryStart.h < N THEN {DiscReq} ELSE {})
                                  \cup RangeReqs:
                           /\ req' = [req EXCEPT ![dp[self]] = r]
                           /\ toPeer' = [toPeer EXCEPT ![dp[self]] = Append(toPeer[dp[self]], r)]
                      /\ UNCHANGED <<anc, toDrv, stale, pend, punished, rejHonest, badFork>>
                   \/ /\ toDrv[dp[self]] # <<>>
                      /\ LET rp == Head(toDrv[dp[self]]) IN
                           LET r == req[dp[self]] IN
                             /\ toDrv' = [toDrv EXCEPT ![dp[self]] = Tail(toDrv[dp[self]])]
                             /\ IF r = NoReq
                                   THEN /\ IF stale[dp[self]]
                                              THEN /\ stale' = [stale EXCEPT ![dp[self]] = FALSE]
                                                   /\ UNCHANGED punished
                                              ELSE /\ IF ~rp.plant /\
                                                         ~(rp.pb.h <= tip /\ st[rp.pb.h] = rp.pb.br)
                                                         THEN /\ punished' = (punished \cup {dp[self]})
                                                         ELSE /\ TRUE
                                                              /\ UNCHANGED punished
                                                   /\ stale' = stale
                                        /\ UNCHANGED << anc, req, pend, 
                                                        rejHonest, badFork >>
                                   ELSE /\ IF rp.pb = r.st
                                              THEN /\ IF rp.plant
                                                         THEN /\ req' = [req EXCEPT ![dp[self]] = NoReq]
                                                              /\ IF anc[rp.pb.h + Cap] = NONE /\ rp.pb.h + Cap > tip
                                                                    THEN /\ anc' = [anc EXCEPT ![rp.pb.h + Cap] = B]
                                                                    ELSE /\ TRUE
                                                                         /\ anc' = anc
                                                              /\ stale' = stale
                                                         ELSE /\ IF r.kind = "D"
                                                                    THEN /\ req' = [req EXCEPT ![dp[self]] = NoReq]
                                                                         /\ IF rp.cnt > 0 /\ rp.pb.h + rp.cnt > tip /\
                                                                               anc[rp.pb.h + rp.cnt] # H
                                                                               THEN /\ anc' = [anc EXCEPT ![rp.pb.h + rp.cnt] = H]
                                                                               ELSE /\ TRUE
                                                                                    /\ anc' = anc
                                                                         /\ stale' = stale
                                                                    ELSE /\ IF r.sb.br # H /\ r.stop > tip /\
                                                                               anc[r.stop] = r.sb.br
                                                                               THEN /\ LET RS == StopRejects(anc, r.stop) IN
                                                                                         LET D == {x \in Peers \ {dp[self]} :
                                                                                                     Discarded(req[x], anc, RS)} IN
                                                                                           /\ stale' =      [x \in Peers |->
                                                                                                       IF x \in D /\ StaleOnDiscard(req[x])
                                                                                                       THEN TRUE ELSE stale[x]]
                                                                                           /\ req' =    [x \in Peers |->
                                                                                                     IF x = dp[self] \/ x \in D THEN NoReq ELSE req[x]]
                                                                                           /\ anc' =    [x \in DOMAIN anc |->
                                                                                                     IF x \in RS THEN NONE ELSE anc[x]]
                                                                               ELSE /\ req' = [req EXCEPT ![dp[self]] = NoReq]
                                                                                    /\ UNCHANGED << anc, 
                                                                                                    stale >>
                                                   /\ UNCHANGED << pend, 
                                                                   rejHonest, 
                                                                   badFork >>
                                              ELSE /\ IF rp.plant
                                                         THEN /\ TRUE
                                                              /\ UNCHANGED << anc, 
                                                                              req, 
                                                                              stale, 
                                                                              pend, 
                                                                              rejHonest, 
                                                                              badFork >>
                                                         ELSE /\ LET vd == Verdict(r, rp.pb, rp.cnt) IN
                                                                   IF vd.v = "fork"
                                                                      THEN /\ IF st[tip] = H
                                                                                 THEN /\ badFork' = TRUE
                                                                                 ELSE /\ TRUE
                                                                                      /\ UNCHANGED badFork
                                                                           /\ req' = [req EXCEPT ![dp[self]] = NoReq]
                                                                           /\ pend' = (pend \cup {[peer |-> dp[self], prev |-> rp.pb.h,
                                                                                                   cnt |-> rp.cnt]})
                                                                           /\ UNCHANGED << anc, 
                                                                                           stale, 
                                                                                           rejHonest >>
                                                                      ELSE /\ IF vd.v = "dispute"
                                                                                 THEN /\ LET R == Rejected(anc, vd.h) IN
                                                                                           LET D == {x \in Peers \ {dp[self]} :
                                                                                                       Discarded(req[x], anc, R)} IN
                                                                                             /\ rejHonest' = (         rejHonest \/
                                                                                                              \E x \in R : anc[x] = H)
                                                                                             /\ stale' =      [x \in Peers |->
                                                                                                         IF x \in D /\ StaleOnDiscard(req[x])
                                                                                                         THEN TRUE ELSE stale[x]]
                                                                                             /\ req' =    [x \in Peers |->
                                                                                                       IF x = dp[self] \/ x \in D THEN NoReq
                                                                                                       ELSE req[x]]
                                                                                             /\ anc' =    [x \in Heights |->
                                                                                                       IF x \in R THEN NONE ELSE anc[x]]
                                                                                 ELSE /\ TRUE
                                                                                      /\ UNCHANGED << anc, 
                                                                                                      req, 
                                                                                                      stale, 
                                                                                                      rejHonest >>
                                                                           /\ UNCHANGED << pend, 
                                                                                           badFork >>
                                        /\ UNCHANGED punished
                      /\ UNCHANGED toPeer
                /\ UNCHANGED << tip, st, plants, dp, tp >>

Timer(self) == /\ req[tp[self]] # NoReq /\ (tp[self] \in BPeers \/ ~Answering(tp[self]))
               /\ punished' = (punished \cup {tp[self]})
               /\ stale' = [stale EXCEPT ![tp[self]] = stale[tp[self]] \/ req[tp[self]].kind = "R"]
               /\ req' = [req EXCEPT ![tp[self]] = NoReq]
               /\ UNCHANGED << tip, st, anc, toPeer, toDrv, pend, plants, 
                               rejHonest, badFork, dp, tp >>

ChainStore == /\ \/ /\ CanCommit
                    /\ LET x == Min(AnchorsAbove) IN
                         LET DD == {y \in Peers : req[y].kind = "D" /\ req[y].stop <= x} IN
                           LET DR == {y \in Peers : req[y].kind = "R" /\ req[y].st.h < x} IN
                             /\ stale' = [y \in Peers |-> IF y \in DR THEN TRUE ELSE stale[y]]
                             /\ req' = [y \in Peers |-> IF y \in DD \cup DR THEN NoReq
                                                        ELSE req[y]]
                             /\ st' = [h \in Heights |-> IF h > tip /\ h <= x THEN H ELSE st[h]]
                             /\ anc' = [h \in Heights |-> IF h <= x THEN NONE ELSE anc[h]]
                             /\ tip' = x
                    /\ UNCHANGED <<pend, punished>>
                 \/ /\ pend # {}
                    /\ \E f \in pend:
                         /\ pend' = pend \ {f}
                         /\ IF f.prev + f.cnt > tip
                               THEN /\ LET e == f.prev + f.cnt IN
                                         LET fh == ForkHeight IN
                                           LET DS == IF Rule = "NoReorgRewind" THEN {}
                                                     ELSE {y \in Peers : req[y].kind \in {"D", "R"}
                                                                         /\ req[y].st.h > fh} IN
                                             LET DD == IF Rule = "NoReorgRewind"
                                                       THEN {y \in Peers : req[y].kind = "D" /\
                                                                           req[y].st = TipBlk}
                                                       ELSE {} IN
                                               LET DR == {y \in Peers : req[y].kind = "R" /\
                                                           (req[y].st.h < e \/
                                                            (Rule # "NoReorgRewind" /\
                                                             req[y].stop > fh))} IN
                                                 /\ stale' =      [y \in Peers |->
                                                             IF y \in DR \cup DS THEN TRUE ELSE stale[y]]
                                                 /\ req' =    [y \in Peers |->
                                                           IF y \in DD \cup DR \cup DS THEN NoReq
                                                           ELSE req[y]]
                                                 /\ st' = [h \in Heights |-> IF h <= e THEN H ELSE st[h]]
                                                 /\ anc' =    [h \in Heights |->
                                                           IF h <= e \/ (Rule # "NoReorgRewind" /\ h > fh)
                                                           THEN NONE ELSE anc[h]]
                                                 /\ tip' = e
                                    /\ UNCHANGED punished
                               ELSE /\ IF f.prev + f.cnt < tip /\
                                          \E h \in (f.prev + 1)..(f.prev + f.cnt) : st[h] # H
                                          THEN /\ punished' = (punished \cup {(f.peer)})
                                          ELSE /\ TRUE
                                               /\ UNCHANGED punished
                                    /\ UNCHANGED << tip, st, anc, req, stale >>
              /\ UNCHANGED << toPeer, toDrv, plants, rejHonest, badFork, dp, 
                              tp >>

Next == ChainStore
           \/ (\E self \in HPeers: HonestPeer(self))
           \/ (\E self \in BPeers: ByzPeer(self))
           \/ (\E self \in {100 + x : x \in Peers}: Driver(self))
           \/ (\E self \in {200 + x : x \in Peers}: Timer(self))

Spec == /\ Init /\ [][Next]_vars
        /\ \A self \in HPeers : WF_vars(HonestPeer(self))
        /\ \A self \in {100 + x : x \in Peers} : WF_vars(Driver(self))
        /\ WF_vars(ChainStore)

\* END TRANSLATION

\* LiveSpec asks fairness of the honest side only: each honest peer, the
\* driver's handling of each honest peer, and the chain store.  The
\* byzantine peers and their driver handling, and the timers, may stall.
\* That is weaker than Spec, so liveness under it is the stronger result.
LiveSpec ==
    /\ Init /\ [][Next]_vars
    /\ \A self \in HPeers : WF_vars(HonestPeer(self))
    /\ \A self \in HPeers : WF_vars(Driver(100 + self))
    /\ WF_vars(ChainStore)

\* Liveness: sync reaches the honest tip.
Liveness == <>Synced

=============================================================================
