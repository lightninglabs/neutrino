package neutrino

// This file holds the header executor's outbound getheaders transport.

import (
	"github.com/btcsuite/btcd/blockchain"
	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
)

// headerTransport owns outbound getheaders delivery. Responses still enter
// through QueueHeaders, and request deadlines remain owned by blockmanager.
type headerTransport interface {
	SendGetHeaders(*ServerPeer, blockchain.BlockLocator,
		*chainhash.Hash) error
}

func (b *blockManager) sendHeaderRequest(peer *ServerPeer,
	locator blockchain.BlockLocator, stopHash *chainhash.Hash) error {

	if b.cfg.HeaderTransport != nil {
		return b.cfg.HeaderTransport.SendGetHeaders(
			peer, locator, stopHash,
		)
	}

	// The message is built here rather than with PushGetHeadersMsg, which
	// drops a request whose first locator hash and stop hash match the
	// previous one to the same peer. Header sync tracks its own request
	// per peer, and the tip probe asks again from an unchanged tip on
	// purpose. A dropped request still arms its deadline, so the peer
	// would be faulted for a request it never received.
	msg := wire.NewMsgGetHeaders()
	msg.HashStop = *stopHash
	for _, hash := range locator {
		if err := msg.AddBlockLocatorHash(hash); err != nil {
			return err
		}
	}
	peer.QueueMessage(msg, nil)

	return nil
}
