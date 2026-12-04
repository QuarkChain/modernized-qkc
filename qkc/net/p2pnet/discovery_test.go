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

package p2pnet

import (
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/p2p/enr"
)

func TestDiscoveryFilter(t *testing.T) {
	discovery := NewDiscovery(42, common.Hash{1})
	t.Cleanup(discovery.Close)
	for _, test := range []struct {
		name  string
		entry enr.Entry
		want  bool
	}{
		{"matching network", &enrEntry{NetworkID: 42, GenesisHash: common.Hash{1}}, true},
		{"different network", &enrEntry{NetworkID: 43, GenesisHash: common.Hash{1}}, false},
		{"different genesis", &enrEntry{NetworkID: 42, GenesisHash: common.Hash{2}}, false},
		{"extended matching network", enr.WithEntry("qkc", []any{uint64(42), common.Hash{1}, uint64(7), []uint64{1, 2}}), true},
		{"extended different network", enr.WithEntry("qkc", []any{uint64(43), common.Hash{1}, uint64(7), []uint64{1, 2}}), false},
		{"extended different genesis", enr.WithEntry("qkc", []any{uint64(42), common.Hash{2}, uint64(7), []uint64{1, 2}}), false},
		{"malformed entry", enr.WithEntry("qkc", []any{uint64(42)}), false},
		{"missing entry", nil, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var record enr.Record
			if test.entry != nil {
				record.Set(test.entry)
			}
			key, err := crypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			if err := enode.SignV4(&record, key); err != nil {
				t.Fatal(err)
			}
			remote, err := enode.New(enode.ValidSchemes, &record)
			if err != nil {
				t.Fatal(err)
			}
			if got := discovery.acceptNode(remote); got != test.want {
				t.Fatalf("acceptNode = %t, want %t", got, test.want)
			}
		})
	}
}
