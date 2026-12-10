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
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core/types"
)

type ethashSearch struct {
	verifier *poswshard.EthashVerifier
}

// NewEthashSearch reuses the consensus engine's Ethash cache for local mining.
func NewEthashSearch(verifier *poswshard.EthashVerifier) NonceSearch {
	return ethashSearch{verifier: verifier}
}

func (s ethashSearch) Search(ctx context.Context, work *MiningWork) (types.BlockNonce, common.Hash, bool) {
	// Low-difficulty mining can finish before the next candidate's timestamp.
	timer := time.NewTimer(time.Until(time.Unix(int64(work.Time), 0)))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return types.BlockNonce{}, common.Hash{}, false
	}
	return s.verifier.SearchNonce(ctx, work.Number, work.SealHash, work.Difficulty, rand.Uint64())
}
