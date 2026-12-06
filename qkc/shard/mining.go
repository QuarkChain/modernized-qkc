// Copyright 2026 The quarkchain Authors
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

package shard

import (
	"context"
	"errors"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/event"
	"github.com/ethereum/go-ethereum/qkc/mining"
)

// BuildMiningWork packages a shard candidate and its adjusted seal difficulty.
func (s *Shard) BuildMiningWork(ctx context.Context, coinbase common.Address) (*mining.Candidate, error) {
	block, difficulty, err := s.CreateBlockToMine(ctx, coinbase)
	if err != nil {
		return nil, err
	}
	header := block.Header()
	sealHash, err := header.QKCSealHash()
	if err != nil {
		return nil, err
	}
	extra, err := header.QKCExtra()
	if err != nil {
		return nil, err
	}
	return &mining.Candidate{
		MiningWork: mining.MiningWork{
			SealHash:   sealHash,
			Number:     block.NumberU64(),
			Difficulty: difficulty,
			Time:       block.Time(),
		},
		Parent: block.ParentHash(),
		Anchor: extra.PrevRootBlock,
		Submit: func(nonce types.BlockNonce, mixHash common.Hash, signature *[65]byte) error {
			if signature != nil {
				return errors.New("shard work does not accept a staking signature")
			}
			sealedHeader, sealedExtra := *header, *extra
			sealedExtra.Nonce, sealedExtra.MixHash = nonce, mixHash
			sealedHeader.Extra = sealedExtra.Encode()
			return s.InsertMinedBlock(block.WithSeal(&sealedHeader))
		},
	}, nil
}

// MiningHead returns the canonical shard head hash and time.
func (s *Shard) MiningHead() (common.Hash, uint64) {
	head := s.CurrentBlock()
	return head.Hash(), head.Time
}

// MiningAnchor returns the root tip that new shard work would reference.
func (s *Shard) MiningAnchor() common.Hash {
	return s.RootTip()
}

// SubscribeMiningHead signals changes to the canonical shard head.
func (s *Shard) SubscribeMiningHead(ch chan<- struct{}) event.Subscription {
	return mining.ForwardHeadEvents(s.SubscribeChainHeadEvent, ch)
}
