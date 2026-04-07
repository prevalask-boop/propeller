package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	pkgerrors "github.com/absmach/propeller/pkg/errors"
	"github.com/fxamacker/cbor/v2"
)

func (svc *service) ConfigureExperiment(ctx context.Context, config ExperimentConfig) error {
	if config.RoundID == "" {
		return pkgerrors.ErrInvalidData
	}

	if len(config.Participants) == 0 {
		return errors.New("编排需要参与者列表")
	}
	if config.TaskWasmImage == "" {
		return errors.New("WASM 编排需要task_wasm_image")
	}
	if config.ModelRef == "" {
		return errors.New("model_ref 是简单的")
	}

	if svc.flCoordinatorURL == "" || svc.httpClient == nil {
		return errors.New("必须为基于 HTTP 的 FL 协调配置 COORDINATOR_URL")
	}

	configJSON, err := json.Marshal(config)
	if err != nil {
		return fmt.Errorf("未能编组实验配置：%w", err)
	}

	experimentsURL := svc.flCoordinatorURL + "/experiments"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, experimentsURL, bytes.NewBuffer(configJSON))
	if err != nil {
		return fmt.Errorf("未能创建请求：%w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := svc.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("无法使用 HTTP 协调器配置实验：%w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("HTTP协调器返回错误：%d", resp.StatusCode)
	}

	svc.logger.InfoContext(ctx, "Configured experiment with FL Coordinator",
		"experiment_id", config.ExperimentID,
		"round_id", config.RoundID)

	roundStartMsg := map[string]any{
		"round_id":        config.RoundID,
		"model_uri":       config.ModelRef,
		"task_wasm_image": config.TaskWasmImage,
		"participants":    config.Participants,
		"hyperparams":     config.Hyperparams,
	}

	topic := svc.baseTopic + "/fl/rounds/start"
	if err := svc.pubsub.Publish(ctx, topic, roundStartMsg); err != nil {
		svc.logger.WarnContext(ctx, "Failed to trigger round start after configuration",
			"round_id", config.RoundID, "error", err)
	} else {
		svc.logger.InfoContext(ctx, "Triggered round start for orchestration",
			"round_id", config.RoundID,
			"participants", len(config.Participants))
	}

	return nil
}

func (svc *service) GetFLTask(ctx context.Context, roundID, propletID string) (FLTask, error) {
	if roundID == "" {
		return FLTask{}, pkgerrors.ErrInvalidData
	}

	if svc.flCoordinatorURL == "" || svc.httpClient == nil {
		return FLTask{}, errors.New("必须配置 COORDINATOR_URL")
	}

	u, err := url.Parse(svc.flCoordinatorURL + "/task")
	if err != nil {
		return FLTask{}, fmt.Errorf("无法解析协调器 URL：%w", err)
	}
	q := u.Query()
	q.Set("round_id", roundID)
	q.Set("proplet_id", propletID)
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), http.NoBody)
	if err != nil {
		return FLTask{}, fmt.Errorf("未能创建请求：%w", err)
	}
	resp, err := svc.httpClient.Do(req)
	if err != nil {
		return FLTask{}, fmt.Errorf("未能将任务请求转发给协调器：%w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return FLTask{}, fmt.Errorf("协商器返回错误：%d", resp.StatusCode)
	}

	var taskResp struct {
		Task FLTask `json:"task"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&taskResp); err != nil {
		return FLTask{}, fmt.Errorf("无法解码协调器响应：%w", err)
	}

	svc.logger.InfoContext(ctx, "Forwarded FL task request to coordinator", "round_id", roundID, "proplet_id", propletID)

	return taskResp.Task, nil
}

func (svc *service) PostFLUpdate(ctx context.Context, update FLUpdate) error {
	if update.RoundID == "" {
		return pkgerrors.ErrInvalidData
	}

	if len(update.Update) == 0 {
		return errors.New("更新数据为空")
	}

	if svc.flCoordinatorURL == "" || svc.httpClient == nil {
		return errors.New("必须配置 COORDINATOR_URL")
	}

	updateJSON, err := json.Marshal(update)
	if err != nil {
		return fmt.Errorf("未发送更新：%w", err)
	}

	updateURL := svc.flCoordinatorURL + "/update"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, updateURL, bytes.NewBuffer(updateJSON))
	if err != nil {
		return fmt.Errorf("未能创建请求：%w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := svc.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("无法将转发更新到 HTTP 协调器：%w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP协调器返回错误：%d", resp.StatusCode)
	}

	svc.logger.InfoContext(ctx, "Forwarded FL update to HTTP coordinator",
		"round_id", update.RoundID,
		"proplet_id", update.PropletID)

	return nil
}

func (svc *service) PostFLUpdateCBOR(ctx context.Context, updateData []byte) error {
	var update FLUpdate

	if err := cbor.Unmarshal(updateData, &update); err != nil {
		return fmt.Errorf("无法解码 CBOR 更新：%w", err)
	}

	return svc.PostFLUpdate(ctx, update)
}

func (svc *service) GetRoundStatus(ctx context.Context, roundID string) (RoundStatus, error) {
	if roundID == "" {
		return RoundStatus{}, pkgerrors.ErrInvalidData
	}

	if svc.flCoordinatorURL == "" || svc.httpClient == nil {
		return RoundStatus{}, errors.New("必须配置 COORDINATOR_URL")
	}

	u, err := url.Parse(fmt.Sprintf("%s/rounds/%s/complete", svc.flCoordinatorURL, url.PathEscape(roundID)))
	if err != nil {
		return RoundStatus{}, fmt.Errorf("无法解析协调器 URL：%w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), http.NoBody)
	if err != nil {
		return RoundStatus{}, fmt.Errorf("未能创建请求：%w", err)
	}
	resp, err := svc.httpClient.Do(req)
	if err != nil {
		return RoundStatus{}, fmt.Errorf("未能将轮次状态请求转发给协调器：%w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return RoundStatus{}, fmt.Errorf("协商器返回错误：%d", resp.StatusCode)
	}

	var statusResp struct {
		Status RoundStatus `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&statusResp); err != nil {
		return RoundStatus{}, fmt.Errorf("无法解码协调器响应：%w", err)
	}

	svc.logger.InfoContext(ctx, "Forwarded round status request to coordinator", "round_id", roundID)

	return statusResp.Status, nil
}
