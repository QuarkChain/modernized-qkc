// Package testutil provides strict adapters for communication tests. Embed an
// adapter and implement the calls the test expects, including allowed no-ops
// and empty responses. Other calls panic with the method name.
//
// Connections recover handler panics and close the connection. Tests expecting
// a disconnect must also verify that the intended handler ran or that invalid
// input was rejected before dispatch.
//
// Interface checks live in the external test package to avoid import cycles.
package testutil
