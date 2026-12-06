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

package mining

import (
	"context"
	"math/rand"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// simulatedSearch seals work without hashing, like pyquarkchain's POW_SIMULATE
// consensus. It waits for an exponentially distributed delay after the
// candidate's timestamp, as PoW block intervals are, and returns a random
// nonce. Chains mined this way must not verify seals.
//
// TODO: Select this search for ConsensusSimulate when wiring local mining in Shard.New.
type simulatedSearch struct {
	blockTime time.Duration
}

// NewSimulatedSearch returns a search sealing work blockTime after its
// timestamp on average.
func NewSimulatedSearch(blockTime time.Duration) NonceSearch {
	return simulatedSearch{blockTime: blockTime}
}

func (s simulatedSearch) Search(ctx context.Context, work *MiningWork) (types.BlockNonce, common.Hash, bool) {
	timer := s.timer(work.Time)
	defer timer.Stop()
	select {
	case <-timer.C:
		return types.EncodeNonce(rand.Uint64()), common.Hash{}, true
	case <-ctx.Done():
		return types.BlockNonce{}, common.Hash{}, false
	}
}

func (s simulatedSearch) timer(timestamp uint64) *time.Timer {
	delay := time.Duration(rand.ExpFloat64() * float64(s.blockTime))
	return time.NewTimer(time.Until(time.Unix(int64(timestamp), 0).Add(delay)))
}

// mine waits once per parent, then builds with the shard headers or transactions
// available at that time, as pyquarkchain does for local POW_SIMULATE.
func (s simulatedSearch) mine(ctx context.Context, m *PoWMiner, changed <-chan struct{}) (*Candidate, error) {
	parent, parentTime := m.backend.MiningHead()
	timer := s.timer(max(uint64(time.Now().Unix()), parentTime+1))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
			if head, _ := m.backend.MiningHead(); head != parent {
				return nil, ErrStaleWork
			}
		case <-timer.C:
			w, err := m.buildWork(ctx, m.config.Coinbase, false)
			if err != nil {
				return nil, err
			}
			if w.Parent != parent {
				return nil, ErrStaleWork
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return w, w.Submit(types.EncodeNonce(rand.Uint64()), common.Hash{}, nil)
		}
	}
}
