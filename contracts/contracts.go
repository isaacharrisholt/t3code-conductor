// Package contracts holds T3 Code's wire contracts at the pinned upstream tag, as written by
// tools/dump-contracts.ts. They are derived from T3 Code's MIT-licensed packages/contracts
// (Copyright (c) T3 Tools Inc.).
package contracts

import (
	_ "embed"
	"encoding/json"
)

//go:embed methods.json
var methodsJSON []byte

type pin struct {
	Tag     string `json:"tag"`
	Commit  string `json:"commit"`
	Methods map[string]struct {
		Stream bool `json:"stream"`
	} `json:"methods"`
}

func load() pin {
	var p pin
	if err := json.Unmarshal(methodsJSON, &p); err != nil {
		panic("contracts/methods.json: " + err.Error())
	}
	return p
}

// Tag is the T3 Code release the contracts come from.
func Tag() string { return load().Tag }

// StreamMethods says, for every method in T3 Code's RPC group, whether it streams.
func StreamMethods() map[string]bool {
	out := map[string]bool{}
	for name, m := range load().Methods {
		out[name] = m.Stream
	}
	return out
}
