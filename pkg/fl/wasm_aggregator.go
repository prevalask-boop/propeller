package fl

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
)

type WasmAggregator struct {
	wasmPath string
	runtime  string
}

func NewWasmAggregator(wasmPath, runtime string) (*WasmAggregator, error) {
	if _, err := os.Stat(wasmPath); err != nil {
		return nil, fmt.Errorf("未找到wasm聚合器文件：%w", err)
	}

	if runtime == "" {
		runtime = "wasmtime"
	}

	return &WasmAggregator{
		wasmPath: wasmPath,
		runtime:  runtime,
	}, nil
}

func (w *WasmAggregator) Aggregate(updates []Update) (Model, error) {
	updatesJSON, err := json.Marshal(updates)
	if err != nil {
		return Model{}, fmt.Errorf("无法整理更新：%w", err)
	}

	cmd := exec.Command(w.runtime, "run", w.wasmPath, "--", string(updatesJSON))
	output, err := cmd.Output()
	if err != nil {
		return Model{}, fmt.Errorf("wasm聚合器执行失败：%w", err)
	}

	var model Model
	if err := json.Unmarshal(output, &model); err != nil {
		return Model{}, fmt.Errorf("无法解组聚合模型：%w", err)
	}

	return model, nil
}
