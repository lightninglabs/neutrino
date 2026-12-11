package neutrino

import (
	"net"
	"testing"
	"time"

	"github.com/btcsuite/btcd/blockchain"
	"github.com/btcsuite/btcd/chaincfg/v2"
	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/peer"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/stretchr/testify/require"
)

// TestSendHeaderRequestRepeats checks that the production header transport
// puts a repeated getheaders request on the wire. btcd's PushGetHeadersMsg
// drops a request whose first locator hash and stop hash match the previous
// one to the same peer. The tip probe asks a peer again from an unchanged tip,
// so a dropped repeat left the probe's deadline to expire and the peer to be
// quarantined for a request it never received.
func TestSendHeaderRequestRepeats(t *testing.T) {
	t.Parallel()

	params := &chaincfg.SimNetParams
	cfg := peer.Config{
		ChainParams:    params,
		Services:       wire.SFNodeNetwork,
		AllowSelfConns: true,
	}
	outgoing, err := peer.NewOutboundPeer(&cfg, "127.0.0.1:18444")
	require.NoError(t, err)

	local, remote := net.Pipe()
	received := make(chan *wire.MsgGetHeaders, 4)
	go func() {
		defer close(received)

		msg, _, err := wire.ReadMessage(
			remote, wire.ProtocolVersion, params.Net,
		)
		if err != nil {
			return
		}
		if _, ok := msg.(*wire.MsgVersion); !ok {
			return
		}
		addr := wire.NewNetAddressIPPort(
			net.IPv4(127, 0, 0, 1), 18444, wire.SFNodeNetwork,
		)
		version := wire.NewMsgVersion(addr, addr, 1, 100)
		version.Services = wire.SFNodeNetwork
		err = wire.WriteMessage(
			remote, version, wire.ProtocolVersion, params.Net,
		)
		if err != nil {
			return
		}

		// The pipe is synchronous, so read the outbound peer's verack
		// before sending ours.
		for {
			msg, _, err := wire.ReadMessage(
				remote, wire.ProtocolVersion, params.Net,
			)
			if err != nil {
				return
			}
			if _, ok := msg.(*wire.MsgVerAck); ok {
				break
			}
		}
		err = wire.WriteMessage(
			remote, wire.NewMsgVerAck(), wire.ProtocolVersion,
			params.Net,
		)
		if err != nil {
			return
		}
		for {
			msg, _, err := wire.ReadMessage(
				remote, wire.ProtocolVersion, params.Net,
			)
			if err != nil {
				return
			}
			if getHeaders, ok := msg.(*wire.MsgGetHeaders); ok {
				received <- getHeaders
			}
		}
	}()
	outgoing.AssociateConnection(swarmPipeConn{local})
	t.Cleanup(func() {
		outgoing.Disconnect()
		_ = remote.Close()
		outgoing.WaitForDisconnect()
	})
	require.Eventually(
		t, outgoing.VerAckReceived, 5*time.Second, time.Millisecond,
	)

	bm := &blockManager{cfg: &blockManagerCfg{}}
	sp := &ServerPeer{Peer: outgoing}
	tip := chainhash.Hash{1}
	locator := blockchain.BlockLocator{&tip}
	var stop chainhash.Hash

	for i := 0; i < 2; i++ {
		require.NoError(t, bm.sendHeaderRequest(sp, locator, &stop))
		select {
		case msg := <-received:
			require.Equal(t, tip, *msg.BlockLocatorHashes[0])
			require.Equal(t, stop, msg.HashStop)

		case <-time.After(5 * time.Second):
			t.Fatalf("getheaders request %d never reached the "+
				"peer", i+1)
		}
	}
}
