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
	"math/big"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
)

func TestEthashSearch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		verifier := poswshard.NewEthashVerifier()
		defer verifier.Close()
		search := NewEthashSearch(verifier)
		work := &MiningWork{
			Number: 1, SealHash: common.Hash{42}, Difficulty: big.NewInt(1),
			Time: uint64(time.Now().Unix()) + 5,
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, _, ok := search.Search(ctx, work); ok {
			t.Fatal("cancelled Ethash search sealed")
		}
		nonce, mixHash, ok := search.Search(t.Context(), work)
		if !ok || time.Now().Before(time.Unix(int64(work.Time), 0)) {
			t.Fatal("Ethash search failed or sealed before the candidate timestamp")
		}
		if err := verifier.Verify(work.Number, work.SealHash, nonce.Uint64(), mixHash, work.Difficulty); err != nil {
			t.Fatalf("Ethash search returned an invalid seal: %v", err)
		}
	})
}
