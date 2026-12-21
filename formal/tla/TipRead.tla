------------------------------- MODULE TipRead -------------------------------
(***************************************************************************)
(* TipRead models how ChainService.BestBlock reads the chain tip while the *)
(* chain store actor connects blocks, connects filter headers and rolls    *)
(* back a reorg, and how the actor publishes the tips readers see.         *)
(*                                                                         *)
(* The chain store actor is one process.  Each label is one store          *)
(* operation or one publication, so a reader on another goroutine can run  *)
(* between any two.  A rollback removes one block at a time, and either    *)
(* store's delete can fail before it applies or apply and then report a    *)
(* failure.  A failure ends the command, and the next command settles and  *)
(* resumes the retained rollback first, as Store.resumePendingRollback     *)
(* does.  The model mirrors these Go functions:                            *)
(*                                                                         *)
(*   Roll, R*       Store.rollBackBlocks.                                  *)
(*   Settle*        Store.settleInterruptedStep.                           *)
(*   Repl*          Store.writeReplacement.                                *)
(*   Snap*          Store.Snapshot and Store.reconcileFilterTip.           *)
(*   Lower          TipFeed.RewindFilterTip.                               *)
(*   reader         ChainService.BestBlock, and for the store read design  *)
(*                  the caller's GetBlockHeader that learns the tip's      *)
(*                  timestamp, as lnd's IsSynced did (lnd#11851).          *)
(*                                                                         *)
(* A block is a branch and a height.  The chain starts on branch A, and    *)
(* the reorg replaces every block above Fork with blocks on branch B.      *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    \* Read picks how BestBlock reads the tip.  "Stores" reads the block
    \* tip, the filter tip and the block at the filter height from the
    \* stores, and the caller then asks for the header by hash to learn its
    \* timestamp.  "Snapshot" reads one snapshot of the published tips,
    \* which carries the timestamp.
    Read,
    \* Order picks how a rollback orders publication and deletes.
    \* "DeleteFirst" deletes a row and then lowers its published tip.
    \* "UnpublishFirst" lowers the published tip and then deletes the row.
    Order,
    \* InitBlocks and InitFilters are the durable tips at the start.
    InitBlocks, InitFilters,
    \* MaxH bounds the block height.
    MaxH,
    \* Fork is the last height the reorg branch shares with branch A, and
    \* ReorgTo is the reorg branch's tip.
    Fork, ReorgTo,
    \* MaxOps bounds the commands the actor runs before it settles.
    MaxOps,
    \* MaxFaults bounds the failed deletes.
    MaxFaults,
    \* MaxReads bounds the BestBlock calls.
    MaxReads

ASSUME Read \in {"Stores", "Snapshot"}
ASSUME Order \in {"DeleteFirst", "UnpublishFirst"}
ASSUME 0 <= InitFilters /\ InitFilters <= InitBlocks /\ InitBlocks <= MaxH
ASSUME 0 <= Fork /\ Fork < InitBlocks /\ Fork < ReorgTo /\ ReorgTo <= MaxH

Heights == 0..MaxH

\* Blk is the block at height h on branch b.  Genesis is on every branch.
Blk(b, h) == IF h = 0 THEN <<"A", 0>> ELSE <<b, h>>

NoBlk == <<"none", 0>>

NoStamp == <<-1, NoBlk>>

Min(a, b) == IF a < b THEN a ELSE b

(* --algorithm TipRead
variables
    \* bt and ft are the durable block and filter header tips.  blk and
    \* flt map each height to its block, or for a filter header the block
    \* it was written for.  Entries above a tip mean nothing.
    bt = InitBlocks,
    ft = InitFilters,
    blk = [h \in Heights |-> Blk("A", h)],
    flt = [h \in Heights |-> Blk("A", h)],
    \* pubB and pubF are the published block and filter tips, a height and
    \* a block, as the tip feed holds them.
    pubB = <<InitBlocks, Blk("A", InitBlocks)>>,
    pubF = <<InitFilters, Blk("A", InitFilters)>>,
    \* target is the height a retained rollback runs to, or -1 when none
    \* is retained.  step is the block removal in flight, or NoStamp.
    target = -1,
    step = NoStamp,
    reorged = FALSE,
    ops = 0,
    faults = 0,
    \* inCall is set while a store read BestBlock is in progress, and seen
    \* collects every stamp that was ready at some instant of the call.
    inCall = FALSE,
    seen = {},
    \* sound is cleared when BestBlock returns a stamp that was not ready
    \* at any instant of its call, and err when a read fails.
    sound = TRUE,
    err = FALSE;

define
    \* Ready is the set of stamps whose header and filter header are both
    \* durable and bound to the same block, for the given stores.
    Ready(b, bl, f, fl) ==
        {<<h, bl[h]>> : h \in {x \in 0..Min(b, f) : fl[x] = bl[x]}}

    ReadyNow == Ready(bt, blk, ft, flt)

    \* Lower is RewindFilterTip: it only ever moves the tip down.
    Lower(p, h) == IF h < p[1] THEN <<h, blk[h]>> ELSE p

    \* Best is BestStamp: the lower of the two published tips.
    Best == IF pubF[1] < pubB[1] THEN pubF ELSE pubB

    Settled == target = -1 /\ pubB = <<bt, blk[bt]>> /\
               pubF = <<ft, blk[ft]>>

    \* PublishedDurable: a reader that snapshots the tip feed and then
    \* reads the store finds both tips, and the filter tip names the block
    \* the block store holds at its height.
    PublishedDurable ==
        /\ pubB[1] <= bt /\ blk[pubB[1]] = pubB[2]
        /\ pubF[1] <= ft /\ flt[pubF[1]] = pubF[2]
        /\ pubF[1] <= bt /\ blk[pubF[1]] = pubF[2]

    \* BestBlockSound: every stamp BestBlock returned had its header and
    \* filter header ready at one instant of the call.
    BestBlockSound == sound

    \* A lower block can be ready too. Select the highest height common
    \* to both published tips, even when publication trails storage.
    BestPublishedHeight == Best[1] = Min(pubB[1], pubF[1])

    \* Once initialized, the actor binds filters to existing blocks and
    \* rewinds filters first. Check both views at every intermediate step.
    DurableTipOrder == ft <= bt
    PublishedTipOrder == pubF[1] <= pubB[1]

    \* NoError: no BestBlock call, and no read its caller makes, fails.
    NoError == ~err

    \* NoStrand: whenever the actor is between commands with no rollback
    \* retained, the published tips are the durable ones.  A tip lowered
    \* before a delete that then failed is brought back by the resume
    \* itself, not left for a later snapshot to heal.
    NoStrand == (pc["actor"] = "Cmd" /\ target = -1) => Settled

    Bounded == faults <= MaxFaults /\ ops <= MaxOps
end define;

\* Observe adds the stamps that are ready after an actor step to the call
\* in progress.  It runs before the step's own store assignments, so the
\* new store state is passed in rather than read.
macro Observe(b, bl, f, fl) begin
    if inCall then
        seen := seen \cup Ready(b, bl, f, fl);
    end if;
end macro;

fair process actor = "actor"
variable cmd = "none";
begin
Cmd:
    if ops >= MaxOps then
        if Settled then
            goto Done;
        else
            cmd := "snapshot";
        end if;
    else
        ops := ops + 1;
        either
            await bt < MaxH; cmd := "connect";
        or
            await ft < bt; cmd := "filter";
        or
            await ~reorged; cmd := "reorg";
        or
            cmd := "snapshot";
        end either;
    end if;

\* Every command resumes a retained rollback before anything else.
Resume:
    if target = -1 then
        goto Body;
    elsif step # NoStamp then
        goto Settle;
    else
        goto Roll;
    end if;

\* settleInterruptedStep works out how far a failed removal got from the
\* durable stores alone.
Settle:
    if bt = step[1] /\ blk[bt] = step[2] then
        if ft >= step[1] then
            \* State 1: nothing was deleted, so the removal repeats.
            step := NoStamp;
            goto Roll;
        else
            \* State 2: the filter header is gone and the block isn't.
            pubF := Lower(pubF, ft);
            if Order = "UnpublishFirst" then
                pubB := <<bt - 1, blk[bt - 1]>>;
            end if;
        end if;
    else
        \* State 3: both are gone, and only the publication was lost.
        assert bt + 1 = step[1];
        goto SettleDone;
    end if;
SettleDel:
    either
        Observe(bt - 1, blk, ft, flt);
        bt := bt - 1;
    or
        await faults < MaxFaults;
        faults := faults + 1;
        goto Cmd;
    or
        await faults < MaxFaults;
        faults := faults + 1;
        Observe(bt - 1, blk, ft, flt);
        bt := bt - 1;
        goto Cmd;
    end either;
SettleDone:
    pubB := <<bt, blk[bt]>>;
    step := NoStamp;

\* rollBackBlocks removes one block per pass until the target.
Roll:
    if bt > target then
        step := <<bt, blk[bt]>>;
    else
        goto ReplWrite;
    end if;
RFilter:
    if bt > ft then
        goto RBlock;
    elsif Order = "UnpublishFirst" then
        pubF := Lower(pubF, bt - 1);
    end if;
RFilterDel:
    either
        Observe(bt, blk, ft - 1, flt);
        ft := ft - 1;
    or
        await faults < MaxFaults;
        faults := faults + 1;
        if Order = "DeleteFirst" then
            goto RRefresh;
        else
            goto Cmd;
        end if;
    or
        await faults < MaxFaults;
        faults := faults + 1;
        Observe(bt, blk, ft - 1, flt);
        ft := ft - 1;
        if Order = "DeleteFirst" then
            goto RRefresh;
        else
            goto Cmd;
        end if;
    end either;
RFilterPub:
    if Order = "DeleteFirst" then
        pubF := Lower(pubF, ft);
    end if;
RBlock:
    if Order = "UnpublishFirst" then
        pubB := <<bt - 1, blk[bt - 1]>>;
    end if;
RBlockDel:
    either
        Observe(bt - 1, blk, ft, flt);
        bt := bt - 1;
    or
        await faults < MaxFaults;
        faults := faults + 1;
        goto Cmd;
    or
        await faults < MaxFaults;
        faults := faults + 1;
        Observe(bt - 1, blk, ft, flt);
        bt := bt - 1;
        goto Cmd;
    end either;
RBlockPub:
    if Order = "DeleteFirst" then
        pubB := <<bt, blk[bt]>>;
    end if;
    step := NoStamp;
    goto Roll;

\* refreshFilterTip, which the delete first design runs after a failed
\* filter delete: it lowers the published filter tip to the durable one.
RRefresh:
    pubF := Lower(pubF, ft);
    goto Cmd;

\* writeReplacement appends the reorg branch, then publishes its tip.
ReplWrite:
    with nb = [h \in Heights |-> IF h > target /\ h <= ReorgTo
                                 THEN Blk("B", h) ELSE blk[h]] do
        Observe(ReorgTo, nb, ft, flt);
        blk := nb;
        bt := ReorgTo;
    end with;
ReplPub:
    pubB := <<bt, blk[bt]>>;
    target := -1;
    if cmd = "reorg" then
        goto Cmd;
    end if;

Body:
    if cmd = "connect" /\ bt < MaxH then
        Observe(bt + 1,
                [blk EXCEPT ![bt + 1] =
                    Blk(IF reorged THEN "B" ELSE "A", bt + 1)],
                ft, flt);
        blk[bt + 1] := Blk(IF reorged THEN "B" ELSE "A", bt + 1);
        bt := bt + 1;
        goto ConnectPub;
    elsif cmd = "filter" /\ ft < bt then
        Observe(bt, blk, ft + 1, [flt EXCEPT ![ft + 1] = blk[ft + 1]]);
        flt[ft + 1] := blk[ft + 1];
        ft := ft + 1;
        goto FilterPub;
    elsif cmd = "reorg" /\ ~reorged /\ bt > Fork then
        reorged := TRUE;
        target := Fork;
        goto Roll;
    elsif cmd = "snapshot" then
        goto SnapBlock;
    else
        goto Cmd;
    end if;
ConnectPub:
    pubB := <<bt, blk[bt]>>;
    goto Cmd;
FilterPub:
    pubF := <<ft, blk[ft]>>;
    goto Cmd;
SnapBlock:
    pubB := <<bt, blk[bt]>>;
SnapFilter:
    if ft > pubF[1] then
        pubF := <<ft, blk[ft]>>;
    end if;
    goto Cmd;
end process;

fair process reader = "reader"
variables n = 0, rb = NoStamp, rf = 0, res = NoStamp;
begin
RLoop:
    while n < MaxReads do
        n := n + 1;
        if Read = "Snapshot" then
            \* One snapshot of the published tips, with the timestamp.
            res := Best;
            sound := sound /\ Best \in ReadyNow;
        else
            \* BlockHeaders.ChainTip.
            rb := <<bt, blk[bt]>>;
            inCall := TRUE;
            seen := ReadyNow;
RTip:
            \* RegFilterHeaders.ChainTip.
            rf := ft;
            seen := seen \cup ReadyNow;
RByHeight:
            \* BlockHeaders.FetchHeaderByHeight, when the filters lag.
            inCall := FALSE;
            if rf < rb[1] /\ rf > bt then
                err := TRUE;
            else
                with r = IF rf < rb[1] THEN <<rf, blk[rf]>> ELSE rb do
                    res := r;
                    sound := sound /\ r \in (seen \cup ReadyNow);
                end with;
RHeader:
                \* The caller's GetBlockHeader for the timestamp.
                if ~(res[1] <= bt /\ blk[res[1]] = res[2]) then
                    err := TRUE;
                end if;
            end if;
        end if;
    end while;
end process;
end algorithm; *)

\* BEGIN TRANSLATION
VARIABLES bt, ft, blk, flt, pubB, pubF, target, step, reorged, ops, faults, 
          inCall, seen, sound, err, pc

(* define statement *)
Ready(b, bl, f, fl) ==
    {<<h, bl[h]>> : h \in {x \in 0..Min(b, f) : fl[x] = bl[x]}}

ReadyNow == Ready(bt, blk, ft, flt)


Lower(p, h) == IF h < p[1] THEN <<h, blk[h]>> ELSE p


Best == IF pubF[1] < pubB[1] THEN pubF ELSE pubB

Settled == target = -1 /\ pubB = <<bt, blk[bt]>> /\
           pubF = <<ft, blk[ft]>>




PublishedDurable ==
    /\ pubB[1] <= bt /\ blk[pubB[1]] = pubB[2]
    /\ pubF[1] <= ft /\ flt[pubF[1]] = pubF[2]
    /\ pubF[1] <= bt /\ blk[pubF[1]] = pubF[2]



BestBlockSound == sound



BestPublishedHeight == Best[1] = Min(pubB[1], pubF[1])



DurableTipOrder == ft <= bt
PublishedTipOrder == pubF[1] <= pubB[1]


NoError == ~err





NoStrand == (pc["actor"] = "Cmd" /\ target = -1) => Settled

Bounded == faults <= MaxFaults /\ ops <= MaxOps

VARIABLES cmd, n, rb, rf, res

vars == << bt, ft, blk, flt, pubB, pubF, target, step, reorged, ops, faults, 
           inCall, seen, sound, err, pc, cmd, n, rb, rf, res >>

ProcSet == {"actor"} \cup {"reader"}

Init == (* Global variables *)
        /\ bt = InitBlocks
        /\ ft = InitFilters
        /\ blk = [h \in Heights |-> Blk("A", h)]
        /\ flt = [h \in Heights |-> Blk("A", h)]
        /\ pubB = <<InitBlocks, Blk("A", InitBlocks)>>
        /\ pubF = <<InitFilters, Blk("A", InitFilters)>>
        /\ target = -1
        /\ step = NoStamp
        /\ reorged = FALSE
        /\ ops = 0
        /\ faults = 0
        /\ inCall = FALSE
        /\ seen = {}
        /\ sound = TRUE
        /\ err = FALSE
        (* Process actor *)
        /\ cmd = "none"
        (* Process reader *)
        /\ n = 0
        /\ rb = NoStamp
        /\ rf = 0
        /\ res = NoStamp
        /\ pc = [self \in ProcSet |-> CASE self = "actor" -> "Cmd"
                                        [] self = "reader" -> "RLoop"]

Cmd == /\ pc["actor"] = "Cmd"
       /\ IF ops >= MaxOps
             THEN /\ IF Settled
                        THEN /\ pc' = [pc EXCEPT !["actor"] = "Done"]
                             /\ cmd' = cmd
                        ELSE /\ cmd' = "snapshot"
                             /\ pc' = [pc EXCEPT !["actor"] = "Resume"]
                  /\ ops' = ops
             ELSE /\ ops' = ops + 1
                  /\ \/ /\ bt < MaxH
                        /\ cmd' = "connect"
                     \/ /\ ft < bt
                        /\ cmd' = "filter"
                     \/ /\ ~reorged
                        /\ cmd' = "reorg"
                     \/ /\ cmd' = "snapshot"
                  /\ pc' = [pc EXCEPT !["actor"] = "Resume"]
       /\ UNCHANGED << bt, ft, blk, flt, pubB, pubF, target, step, reorged, 
                       faults, inCall, seen, sound, err, n, rb, rf, res >>

Resume == /\ pc["actor"] = "Resume"
          /\ IF target = -1
                THEN /\ pc' = [pc EXCEPT !["actor"] = "Body"]
                ELSE /\ IF step # NoStamp
                           THEN /\ pc' = [pc EXCEPT !["actor"] = "Settle"]
                           ELSE /\ pc' = [pc EXCEPT !["actor"] = "Roll"]
          /\ UNCHANGED << bt, ft, blk, flt, pubB, pubF, target, step, reorged, 
                          ops, faults, inCall, seen, sound, err, cmd, n, rb, 
                          rf, res >>

Settle == /\ pc["actor"] = "Settle"
          /\ IF bt = step[1] /\ blk[bt] = step[2]
                THEN /\ IF ft >= step[1]
                           THEN /\ step' = NoStamp
                                /\ pc' = [pc EXCEPT !["actor"] = "Roll"]
                                /\ UNCHANGED << pubB, pubF >>
                           ELSE /\ pubF' = Lower(pubF, ft)
                                /\ IF Order = "UnpublishFirst"
                                      THEN /\ pubB' = <<bt - 1, blk[bt - 1]>>
                                      ELSE /\ TRUE
                                           /\ pubB' = pubB
                                /\ pc' = [pc EXCEPT !["actor"] = "SettleDel"]
                                /\ step' = step
                ELSE /\ Assert(bt + 1 = step[1], 
                               "Failure of assertion at line 208, column 9.")
                     /\ pc' = [pc EXCEPT !["actor"] = "SettleDone"]
                     /\ UNCHANGED << pubB, pubF, step >>
          /\ UNCHANGED << bt, ft, blk, flt, target, reorged, ops, faults, 
                          inCall, seen, sound, err, cmd, n, rb, rf, res >>

SettleDel == /\ pc["actor"] = "SettleDel"
             /\ \/ /\ IF inCall
                         THEN /\ seen' = (seen \cup Ready((bt - 1), blk, ft, flt))
                         ELSE /\ TRUE
                              /\ seen' = seen
                   /\ bt' = bt - 1
                   /\ pc' = [pc EXCEPT !["actor"] = "SettleDone"]
                   /\ UNCHANGED faults
                \/ /\ faults < MaxFaults
                   /\ faults' = faults + 1
                   /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
                   /\ UNCHANGED <<bt, seen>>
                \/ /\ faults < MaxFaults
                   /\ faults' = faults + 1
                   /\ IF inCall
                         THEN /\ seen' = (seen \cup Ready((bt - 1), blk, ft, flt))
                         ELSE /\ TRUE
                              /\ seen' = seen
                   /\ bt' = bt - 1
                   /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
             /\ UNCHANGED << ft, blk, flt, pubB, pubF, target, step, reorged, 
                             ops, inCall, sound, err, cmd, n, rb, rf, res >>

SettleDone == /\ pc["actor"] = "SettleDone"
              /\ pubB' = <<bt, blk[bt]>>
              /\ step' = NoStamp
              /\ pc' = [pc EXCEPT !["actor"] = "Roll"]
              /\ UNCHANGED << bt, ft, blk, flt, pubF, target, reorged, ops, 
                              faults, inCall, seen, sound, err, cmd, n, rb, rf, 
                              res >>

Roll == /\ pc["actor"] = "Roll"
        /\ IF bt > target
              THEN /\ step' = <<bt, blk[bt]>>
                   /\ pc' = [pc EXCEPT !["actor"] = "RFilter"]
              ELSE /\ pc' = [pc EXCEPT !["actor"] = "ReplWrite"]
                   /\ step' = step
        /\ UNCHANGED << bt, ft, blk, flt, pubB, pubF, target, reorged, ops, 
                        faults, inCall, seen, sound, err, cmd, n, rb, rf, res >>

RFilter == /\ pc["actor"] = "RFilter"
           /\ IF bt > ft
                 THEN /\ pc' = [pc EXCEPT !["actor"] = "RBlock"]
                      /\ pubF' = pubF
                 ELSE /\ IF Order = "UnpublishFirst"
                            THEN /\ pubF' = Lower(pubF, bt - 1)
                            ELSE /\ TRUE
                                 /\ pubF' = pubF
                      /\ pc' = [pc EXCEPT !["actor"] = "RFilterDel"]
           /\ UNCHANGED << bt, ft, blk, flt, pubB, target, step, reorged, ops, 
                           faults, inCall, seen, sound, err, cmd, n, rb, rf, 
                           res >>

RFilterDel == /\ pc["actor"] = "RFilterDel"
              /\ \/ /\ IF inCall
                          THEN /\ seen' = (seen \cup Ready(bt, blk, (ft - 1), flt))
                          ELSE /\ TRUE
                               /\ seen' = seen
                    /\ ft' = ft - 1
                    /\ pc' = [pc EXCEPT !["actor"] = "RFilterPub"]
                    /\ UNCHANGED faults
                 \/ /\ faults < MaxFaults
                    /\ faults' = faults + 1
                    /\ IF Order = "DeleteFirst"
                          THEN /\ pc' = [pc EXCEPT !["actor"] = "RRefresh"]
                          ELSE /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
                    /\ UNCHANGED <<ft, seen>>
                 \/ /\ faults < MaxFaults
                    /\ faults' = faults + 1
                    /\ IF inCall
                          THEN /\ seen' = (seen \cup Ready(bt, blk, (ft - 1), flt))
                          ELSE /\ TRUE
                               /\ seen' = seen
                    /\ ft' = ft - 1
                    /\ IF Order = "DeleteFirst"
                          THEN /\ pc' = [pc EXCEPT !["actor"] = "RRefresh"]
                          ELSE /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
              /\ UNCHANGED << bt, blk, flt, pubB, pubF, target, step, reorged, 
                              ops, inCall, sound, err, cmd, n, rb, rf, res >>

RFilterPub == /\ pc["actor"] = "RFilterPub"
              /\ IF Order = "DeleteFirst"
                    THEN /\ pubF' = Lower(pubF, ft)
                    ELSE /\ TRUE
                         /\ pubF' = pubF
              /\ pc' = [pc EXCEPT !["actor"] = "RBlock"]
              /\ UNCHANGED << bt, ft, blk, flt, pubB, target, step, reorged, 
                              ops, faults, inCall, seen, sound, err, cmd, n, 
                              rb, rf, res >>

RBlock == /\ pc["actor"] = "RBlock"
          /\ IF Order = "UnpublishFirst"
                THEN /\ pubB' = <<bt - 1, blk[bt - 1]>>
                ELSE /\ TRUE
                     /\ pubB' = pubB
          /\ pc' = [pc EXCEPT !["actor"] = "RBlockDel"]
          /\ UNCHANGED << bt, ft, blk, flt, pubF, target, step, reorged, ops, 
                          faults, inCall, seen, sound, err, cmd, n, rb, rf, 
                          res >>

RBlockDel == /\ pc["actor"] = "RBlockDel"
             /\ \/ /\ IF inCall
                         THEN /\ seen' = (seen \cup Ready((bt - 1), blk, ft, flt))
                         ELSE /\ TRUE
                              /\ seen' = seen
                   /\ bt' = bt - 1
                   /\ pc' = [pc EXCEPT !["actor"] = "RBlockPub"]
                   /\ UNCHANGED faults
                \/ /\ faults < MaxFaults
                   /\ faults' = faults + 1
                   /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
                   /\ UNCHANGED <<bt, seen>>
                \/ /\ faults < MaxFaults
                   /\ faults' = faults + 1
                   /\ IF inCall
                         THEN /\ seen' = (seen \cup Ready((bt - 1), blk, ft, flt))
                         ELSE /\ TRUE
                              /\ seen' = seen
                   /\ bt' = bt - 1
                   /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
             /\ UNCHANGED << ft, blk, flt, pubB, pubF, target, step, reorged, 
                             ops, inCall, sound, err, cmd, n, rb, rf, res >>

RBlockPub == /\ pc["actor"] = "RBlockPub"
             /\ IF Order = "DeleteFirst"
                   THEN /\ pubB' = <<bt, blk[bt]>>
                   ELSE /\ TRUE
                        /\ pubB' = pubB
             /\ step' = NoStamp
             /\ pc' = [pc EXCEPT !["actor"] = "Roll"]
             /\ UNCHANGED << bt, ft, blk, flt, pubF, target, reorged, ops, 
                             faults, inCall, seen, sound, err, cmd, n, rb, rf, 
                             res >>

RRefresh == /\ pc["actor"] = "RRefresh"
            /\ pubF' = Lower(pubF, ft)
            /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
            /\ UNCHANGED << bt, ft, blk, flt, pubB, target, step, reorged, ops, 
                            faults, inCall, seen, sound, err, cmd, n, rb, rf, 
                            res >>

ReplWrite == /\ pc["actor"] = "ReplWrite"
             /\ LET nb == [h \in Heights |-> IF h > target /\ h <= ReorgTo
                                             THEN Blk("B", h) ELSE blk[h]] IN
                  /\ IF inCall
                        THEN /\ seen' = (seen \cup Ready(ReorgTo, nb, ft, flt))
                        ELSE /\ TRUE
                             /\ seen' = seen
                  /\ blk' = nb
                  /\ bt' = ReorgTo
             /\ pc' = [pc EXCEPT !["actor"] = "ReplPub"]
             /\ UNCHANGED << ft, flt, pubB, pubF, target, step, reorged, ops, 
                             faults, inCall, sound, err, cmd, n, rb, rf, res >>

ReplPub == /\ pc["actor"] = "ReplPub"
           /\ pubB' = <<bt, blk[bt]>>
           /\ target' = -1
           /\ IF cmd = "reorg"
                 THEN /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
                 ELSE /\ pc' = [pc EXCEPT !["actor"] = "Body"]
           /\ UNCHANGED << bt, ft, blk, flt, pubF, step, reorged, ops, faults, 
                           inCall, seen, sound, err, cmd, n, rb, rf, res >>

Body == /\ pc["actor"] = "Body"
        /\ IF cmd = "connect" /\ bt < MaxH
              THEN /\ IF inCall
                         THEN /\ seen' = (seen \cup Ready((bt + 1), ([blk EXCEPT ![bt + 1] =
                                                                         Blk(IF reorged THEN "B" ELSE "A", bt + 1)]), ft, flt))
                         ELSE /\ TRUE
                              /\ seen' = seen
                   /\ blk' = [blk EXCEPT ![bt + 1] = Blk(IF reorged THEN "B" ELSE "A", bt + 1)]
                   /\ bt' = bt + 1
                   /\ pc' = [pc EXCEPT !["actor"] = "ConnectPub"]
                   /\ UNCHANGED << ft, flt, target, reorged >>
              ELSE /\ IF cmd = "filter" /\ ft < bt
                         THEN /\ IF inCall
                                    THEN /\ seen' = (seen \cup Ready(bt, blk, (ft + 1), ([flt EXCEPT ![ft + 1] = blk[ft + 1]])))
                                    ELSE /\ TRUE
                                         /\ seen' = seen
                              /\ flt' = [flt EXCEPT ![ft + 1] = blk[ft + 1]]
                              /\ ft' = ft + 1
                              /\ pc' = [pc EXCEPT !["actor"] = "FilterPub"]
                              /\ UNCHANGED << target, reorged >>
                         ELSE /\ IF cmd = "reorg" /\ ~reorged /\ bt > Fork
                                    THEN /\ reorged' = TRUE
                                         /\ target' = Fork
                                         /\ pc' = [pc EXCEPT !["actor"] = "Roll"]
                                    ELSE /\ IF cmd = "snapshot"
                                               THEN /\ pc' = [pc EXCEPT !["actor"] = "SnapBlock"]
                                               ELSE /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
                                         /\ UNCHANGED << target, reorged >>
                              /\ UNCHANGED << ft, flt, seen >>
                   /\ UNCHANGED << bt, blk >>
        /\ UNCHANGED << pubB, pubF, step, ops, faults, inCall, sound, err, cmd, 
                        n, rb, rf, res >>

ConnectPub == /\ pc["actor"] = "ConnectPub"
              /\ pubB' = <<bt, blk[bt]>>
              /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
              /\ UNCHANGED << bt, ft, blk, flt, pubF, target, step, reorged, 
                              ops, faults, inCall, seen, sound, err, cmd, n, 
                              rb, rf, res >>

FilterPub == /\ pc["actor"] = "FilterPub"
             /\ pubF' = <<ft, blk[ft]>>
             /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
             /\ UNCHANGED << bt, ft, blk, flt, pubB, target, step, reorged, 
                             ops, faults, inCall, seen, sound, err, cmd, n, rb, 
                             rf, res >>

SnapBlock == /\ pc["actor"] = "SnapBlock"
             /\ pubB' = <<bt, blk[bt]>>
             /\ pc' = [pc EXCEPT !["actor"] = "SnapFilter"]
             /\ UNCHANGED << bt, ft, blk, flt, pubF, target, step, reorged, 
                             ops, faults, inCall, seen, sound, err, cmd, n, rb, 
                             rf, res >>

SnapFilter == /\ pc["actor"] = "SnapFilter"
              /\ IF ft > pubF[1]
                    THEN /\ pubF' = <<ft, blk[ft]>>
                    ELSE /\ TRUE
                         /\ pubF' = pubF
              /\ pc' = [pc EXCEPT !["actor"] = "Cmd"]
              /\ UNCHANGED << bt, ft, blk, flt, pubB, target, step, reorged, 
                              ops, faults, inCall, seen, sound, err, cmd, n, 
                              rb, rf, res >>

actor == Cmd \/ Resume \/ Settle \/ SettleDel \/ SettleDone \/ Roll
            \/ RFilter \/ RFilterDel \/ RFilterPub \/ RBlock \/ RBlockDel
            \/ RBlockPub \/ RRefresh \/ ReplWrite \/ ReplPub \/ Body
            \/ ConnectPub \/ FilterPub \/ SnapBlock \/ SnapFilter

RLoop == /\ pc["reader"] = "RLoop"
         /\ IF n < MaxReads
               THEN /\ n' = n + 1
                    /\ IF Read = "Snapshot"
                          THEN /\ res' = Best
                               /\ sound' = (sound /\ Best \in ReadyNow)
                               /\ pc' = [pc EXCEPT !["reader"] = "RLoop"]
                               /\ UNCHANGED << inCall, seen, rb >>
                          ELSE /\ rb' = <<bt, blk[bt]>>
                               /\ inCall' = TRUE
                               /\ seen' = ReadyNow
                               /\ pc' = [pc EXCEPT !["reader"] = "RTip"]
                               /\ UNCHANGED << sound, res >>
               ELSE /\ pc' = [pc EXCEPT !["reader"] = "Done"]
                    /\ UNCHANGED << inCall, seen, sound, n, rb, res >>
         /\ UNCHANGED << bt, ft, blk, flt, pubB, pubF, target, step, reorged, 
                         ops, faults, err, cmd, rf >>

RTip == /\ pc["reader"] = "RTip"
        /\ rf' = ft
        /\ seen' = (seen \cup ReadyNow)
        /\ pc' = [pc EXCEPT !["reader"] = "RByHeight"]
        /\ UNCHANGED << bt, ft, blk, flt, pubB, pubF, target, step, reorged, 
                        ops, faults, inCall, sound, err, cmd, n, rb, res >>

RByHeight == /\ pc["reader"] = "RByHeight"
             /\ inCall' = FALSE
             /\ IF rf < rb[1] /\ rf > bt
                   THEN /\ err' = TRUE
                        /\ pc' = [pc EXCEPT !["reader"] = "RLoop"]
                        /\ UNCHANGED << sound, res >>
                   ELSE /\ LET r == IF rf < rb[1] THEN <<rf, blk[rf]>> ELSE rb IN
                             /\ res' = r
                             /\ sound' = (sound /\ r \in (seen \cup ReadyNow))
                        /\ pc' = [pc EXCEPT !["reader"] = "RHeader"]
                        /\ err' = err
             /\ UNCHANGED << bt, ft, blk, flt, pubB, pubF, target, step, 
                             reorged, ops, faults, seen, cmd, n, rb, rf >>

RHeader == /\ pc["reader"] = "RHeader"
           /\ IF ~(res[1] <= bt /\ blk[res[1]] = res[2])
                 THEN /\ err' = TRUE
                 ELSE /\ TRUE
                      /\ err' = err
           /\ pc' = [pc EXCEPT !["reader"] = "RLoop"]
           /\ UNCHANGED << bt, ft, blk, flt, pubB, pubF, target, step, reorged, 
                           ops, faults, inCall, seen, sound, cmd, n, rb, rf, 
                           res >>

reader == RLoop \/ RTip \/ RByHeight \/ RHeader

(* Allow infinite stuttering to prevent deadlock on termination. *)
Terminating == /\ \A self \in ProcSet: pc[self] = "Done"
               /\ UNCHANGED vars

Next == actor \/ reader
           \/ Terminating

Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(actor)
        /\ WF_vars(reader)

Termination == <>(\A self \in ProcSet: pc[self] = "Done")

\* END TRANSLATION

\* Terminates: the actor settles and stops.
Terminates == <>(pc["actor"] = "Done")
=============================================================================
