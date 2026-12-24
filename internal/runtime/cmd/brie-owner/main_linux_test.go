// Copyright (c) 2026 Arnaud Meukam. All rights reserved.
// Proprietary license: see LICENSE in the repository root.

package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []string
		want string
	}{
		{name: "help", args: []string{"--help"}},
		{name: "unknown flag", args: []string{"--unknown"}, want: "parse owner flags"},
		{name: "positional", args: []string{"unexpected"}, want: "no positional"},
		{name: "missing configuration", want: "absolute fresh directory"},
		{name: "invalid duration", args: []string{"--timeout=bad"}, want: "parse owner flags"},
		{name: "reserved CID", args: []string{"--guest-cid=2"}, want: "guest CID"},
		{name: "any CID", args: []string{"--guest-cid=4294967295"}, want: "guest CID"},
		{name: "CID overflow", args: []string{"--guest-cid=4294967296"}, want: "guest CID"},
		{name: "enabled CID", args: []string{"--guest-cid=3"}, want: "absolute fresh directory"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var output bytes.Buffer
			err := run(t.Context(), tt.args, &output)
			if tt.want == "" {
				if err != nil || !strings.Contains(output.String(), "Usage of brie-owner") {
					t.Fatalf("help: %v %q", err, output.String())
				}
			} else if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("run: %v, want %s", err, tt.want)
			}
		})
	}
}
