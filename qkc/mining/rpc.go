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

package mining

import (
	"errors"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

// MiningWorkUnavailableCode tells a miner to fetch work again because the
// chain is not ready or the candidate is stale or missing.
const MiningWorkUnavailableCode = -32020

type workUnavailable struct{ error }

func (workUnavailable) ErrorCode() int  { return MiningWorkUnavailableCode }
func (e workUnavailable) Unwrap() error { return e.error }

// RPCError marks stale or missing work and the chain's not-ready error as retryable.
func RPCError(err, notReady error) error {
	if errors.Is(err, ErrStaleWork) || errors.Is(err, ErrUnknownWork) || errors.Is(err, notReady) {
		return workUnavailable{err}
	}
	return err
}

// RPCMiningWork is the JSON-RPC result of qkc_getWork and root_getWork.
// Shards return the effective difficulty. Roots return the base difficulty
// and an optional divider for the authorized PoSW signer.
type RPCMiningWork struct {
	SealHash    common.Hash    `json:"sealHash"`
	Number      hexutil.Uint64 `json:"number"`
	Difficulty  *hexutil.Big   `json:"difficulty"`
	Time        hexutil.Uint64 `json:"time"`
	DiffDivider hexutil.Uint64 `json:"diffDivider,omitempty"`
}

// ToRPC converts the work's numeric fields to JSON-RPC hex quantities.
func (w *MiningWork) ToRPC() *RPCMiningWork {
	return &RPCMiningWork{
		SealHash:    w.SealHash,
		Number:      hexutil.Uint64(w.Number),
		Difficulty:  (*hexutil.Big)(w.Difficulty),
		Time:        hexutil.Uint64(w.Time),
		DiffDivider: hexutil.Uint64(w.DiffDivider),
	}
}
