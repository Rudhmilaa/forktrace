//go:build js && wasm

// Run the same retry model as the API in a visitor's browser.
package main

import (
	"encoding/json"
	"forktrace/internal/event"
	"forktrace/internal/simulate"
	"syscall/js"
)

func main() {
	js.Global().Set("compareRetry", js.FuncOf(func(_ js.Value, args []js.Value) any {
		var events []event.Event
		if len(args) != 3 || json.Unmarshal([]byte(args[0].String()), &events) != nil {
			return nil
		}
		result, err := simulate.Compare(events, int64(args[1].Float()), uint64(args[2].Float()))
		if err != nil {
			return nil
		}
		data, err := json.Marshal(result)
		if err != nil {
			return nil
		}
		return string(data)
	}))
	select {}
}
