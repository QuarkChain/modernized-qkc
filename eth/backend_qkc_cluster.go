package eth

import (
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

var _ slavenet.SlaveBackend = (*Ethereum)(nil)

func (s *Ethereum) Init(root *qkctypes.RootBlock) error {
	return s.shard.Init(root)
}

func (s *Ethereum) AddRootBlock(root *qkctypes.RootBlock) (bool, error) {
	return s.shard.AddRootBlock(root)
}

func (s *Ethereum) GetRootChainStakes(address common.Address, hash common.Hash) (*uint256.Int, common.Address, error) {
	return s.shard.GetRootChainStakes(address, hash)
}

func (s *Ethereum) GetUnconfirmedHeaderList() ([]*types.Header, error) {
	return s.shard.GetUnconfirmedHeaderList()
}

func (s *Ethereum) AddXshardTxList(hash common.Hash, deposits []*types.DepositTx) error {
	return s.shard.AddXshardTxList(hash, deposits)
}

func (s *Ethereum) GetShardHeaders(hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error) {
	return s.shard.GetShardHeaders(hash, height, limit, skip, reverse)
}

func (s *Ethereum) GetShardBlocks(hashes []common.Hash) ([]*types.Block, error) {
	return s.shard.GetShardBlocks(hashes)
}

func (s *Ethereum) HandleNewTip(peerID uint64, rootTip *qkctypes.RootBlockHeader, shardTip *types.Header) error {
	// TODO: Forward the announced tips and source peer ID to the shard synchronizer.
	return nil
}

func (s *Ethereum) HandleNewTransactions(peerID uint64, transactions types.Transactions) error {
	// TODO: Validate and accept transactions through the pool before relaying them,
	// excluding the source peer. Coordinate with local transaction propagation to
	// broadcast accepted transactions once and avoid duplicate broadcasts.
	return nil
}
