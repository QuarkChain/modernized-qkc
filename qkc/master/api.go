// Copyright 2026-2027 The quarkchain Authors
// This file is part of the quarkchain library.
//
// The quarkchain library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The quarkchain library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the quarkchain library. If not, see <http://www.gnu.org/licenses/>.

package master

import (
	"context"
	"errors"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/consensus"
	coretypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rpc"
)

// API is the public JSON-RPC adapter registered with node under "root".
// It serves the same role as geth's internal/ethapi RPC services.
// It delegates root queries to APIBackend and converts results to RPC JSON;
// missing records become JSON null.
type API struct {
	backend *APIBackend
}

// GetHeaderByNumber returns a canonical root header as RPC JSON.
func (api *API) GetHeaderByNumber(ctx context.Context, number rpc.BlockNumber) (map[string]interface{}, error) {
	header, err := api.backend.HeaderByNumber(ctx, number)
	if err != nil || header == nil {
		return nil, err
	}
	return rpcMarshalRootHeader(header), nil
}

// GetHeaderByHash returns a root header from any stored branch as RPC JSON.
func (api *API) GetHeaderByHash(ctx context.Context, hash common.Hash) (map[string]interface{}, error) {
	header, err := api.backend.HeaderByHash(ctx, hash)
	if err != nil || header == nil {
		return nil, err
	}
	return rpcMarshalRootHeader(header), nil
}

// GetBlockByNumber returns a canonical root block, including its body, as RPC JSON.
func (api *API) GetBlockByNumber(ctx context.Context, number rpc.BlockNumber) (map[string]interface{}, error) {
	block, err := api.backend.BlockByNumber(ctx, number)
	if err != nil || block == nil {
		return nil, err
	}
	return rpcMarshalRootBlock(block), nil
}

// GetBlockByHash returns a root block from any stored branch as RPC JSON.
func (api *API) GetBlockByHash(ctx context.Context, hash common.Hash) (map[string]interface{}, error) {
	block, err := api.backend.BlockByHash(ctx, hash)
	if err != nil || block == nil {
		return nil, err
	}
	return rpcMarshalRootBlock(block), nil
}

type miningAPI struct {
	backend *APIBackend
}

// MiningWork is the root_getWork result. Difficulty is the base difficulty
// before any PoSW discount available to the authorized signer.
type MiningWork struct {
	SealHash    common.Hash    `json:"sealHash"`
	Number      hexutil.Uint64 `json:"number"`
	Difficulty  *hexutil.Big   `json:"difficulty"`
	Time        hexutil.Uint64 `json:"time"`
	DiffDivider hexutil.Uint64 `json:"diffDivider,omitempty"`
}

func (api *miningAPI) GetWork(ctx context.Context, coinbase *common.Address) (*MiningWork, error) {
	work, err := api.backend.GetWork(ctx, coinbase)
	if err != nil {
		return nil, miningRPCError(err)
	}
	return &MiningWork{
		SealHash:    work.SealHash,
		Number:      hexutil.Uint64(work.Number),
		Difficulty:  (*hexutil.Big)(work.Difficulty),
		Time:        hexutil.Uint64(work.Time),
		DiffDivider: hexutil.Uint64(work.DiffDivider),
	}, nil
}

type miningSignature [crypto.SignatureLength]byte

func (s *miningSignature) UnmarshalText(input []byte) error {
	return hexutil.UnmarshalFixedText("signature", input, s[:])
}

func (api *miningAPI) SubmitWork(ctx context.Context, sealHash common.Hash, nonce coretypes.BlockNonce, mixHash common.Hash, signature *miningSignature) (bool, error) {
	if err := api.backend.SubmitWork(ctx, sealHash, nonce, mixHash, (*[crypto.SignatureLength]byte)(signature)); err != nil {
		return false, miningRPCError(err)
	}
	return true, nil
}

// MiningWorkUnavailableCode tells miners to fetch fresh work when the root chain
// is not ready, the work is stale or unknown, or the candidate timestamp is too
// far in the future.
const MiningWorkUnavailableCode = -32020

type miningWorkUnavailable struct{ error }

func (miningWorkUnavailable) ErrorCode() int { return MiningWorkUnavailableCode }

func miningRPCError(err error) error {
	if errors.Is(err, errMiningNotReady) || errors.Is(err, consensus.ErrFutureBlock) ||
		errors.Is(err, mining.ErrStaleWork) || errors.Is(err, mining.ErrUnknownWork) {
		return miningWorkUnavailable{err}
	}
	return err
}

// rpcMarshalRootHeader keeps RootBlockHeader's JSON field names and uses geth's
// hex encoders for quantities and byte strings, without Python legacy aliases.
// Root header JSON is currently used only for API responses. Storage and cluster
// messages use SSZ, so conversion stays here instead of adding JSON methods to
// RootBlockHeader.
func rpcMarshalRootHeader(header *types.RootBlockHeader) map[string]interface{} {
	return map[string]interface{}{
		"version":         hexutil.Uint64(header.Version),
		"number":          hexutil.Uint64(header.Number),
		"hash":            header.Hash(),
		"parentHash":      header.ParentHash,
		"shardHeaderHash": header.ShardHeaderHash,
		"miner":           header.Coinbase,
		"coinbaseAmount":  hexutil.U256(header.CoinbaseAmount),
		"timestamp":       hexutil.Uint64(header.Time),
		"difficulty":      hexutil.U256(header.Difficulty),
		"totalDifficulty": hexutil.U256(header.TotalDifficulty),
		"extraData":       hexutil.Bytes(header.Extra),
		"nonce":           hexutil.Uint64(header.Nonce),
		"mixHash":         header.MixDigest,
		"signature":       hexutil.Bytes(header.Signature[:]),
	}
}

// rpcMarshalRootBlock adds shard headers, tracking data and SSZ size to the
// header fields. Empty shard header lists are encoded as [] rather than null.
func rpcMarshalRootBlock(block *types.RootBlock) map[string]interface{} {
	result := rpcMarshalRootHeader(block.Header())
	headers := block.ShardBlockHeaders()
	if headers == nil {
		headers = make(types.ShardBlockHeaders, 0)
	}
	// Shard headers already implement geth's JSON encoding, including their hash.
	result["shardBlockHeaders"] = headers
	result["trackingData"] = hexutil.Bytes(block.TrackingData())
	result["size"] = hexutil.Uint64(block.Size())
	return result
}
