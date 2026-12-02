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

// Package qkcnet contains types shared by QKC network services and their clients.
package qkcnet

import qkctypes "github.com/ethereum/go-ethereum/qkc/types"

// TODO: Move the shared internal communication types from clusternet in a separate PR.

// RootHeadersResult contains the root tip and headers returned by a query.
type RootHeadersResult struct {
	RootTip *qkctypes.RootBlockHeader
	Headers []*qkctypes.RootBlockHeader
}
