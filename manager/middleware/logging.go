package middleware

import (
	"context"
	"log/slog"
	"time"

	"github.com/absmach/propeller/manager"
	"github.com/absmach/propeller/pkg/proplet"
	"github.com/absmach/propeller/pkg/task"
)

type loggingMiddleware struct {
	logger *slog.Logger
	svc    manager.Service
}

func Logging(logger *slog.Logger, svc manager.Service) manager.Service {
	return &loggingMiddleware{
		logger: logger,
		svc:    svc,
	}
}

func (lm *loggingMiddleware) GetProplet(ctx context.Context, id string) (resp proplet.Proplet, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("proplet",
				slog.String("id", id),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("获取proplet失败", args...)

			return
		}
		lm.logger.Info("获得财产 成功完成", args...)
	}(time.Now())

	return lm.svc.GetProplet(ctx, id)
}

func (lm *loggingMiddleware) ListProplets(ctx context.Context, offset, limit uint64) (resp proplet.PropletPage, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Uint64("offset", offset),
			slog.Uint64("limit", limit),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("发货失败", args...)

			return
		}
		lm.logger.Info("已成功完成的项目", args...)
	}(time.Now())

	return lm.svc.ListProplets(ctx, offset, limit)
}

func (lm *loggingMiddleware) SelectProplet(ctx context.Context, t task.Task) (w proplet.Proplet, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("task",
				slog.String("name", t.Name),
				slog.String("id", t.ID),
			),
			slog.Group("proplet",
				slog.String("name", w.Name),
				slog.String("id", w.ID),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("选择 proplet 失败", args...)

			return
		}
		lm.logger.Info("选择proplet 成功完成", args...)
	}(time.Now())

	return lm.svc.SelectProplet(ctx, t)
}

func (lm *loggingMiddleware) DeleteProplet(ctx context.Context, id string) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("proplet",
				slog.String("id", id),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("删除子失败", args...)

			return
		}
		lm.logger.Info("删除 proplet 成功完成", args...)
	}(time.Now())

	return lm.svc.DeleteProplet(ctx, id)
}

func (lm *loggingMiddleware) CreateTask(ctx context.Context, t task.Task) (resp task.Task, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("task",
				slog.String("name", t.Name),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("保存任务失败", args...)

			return
		}
		lm.logger.Info("保存任务成功完成", args...)
	}(time.Now())

	return lm.svc.CreateTask(ctx, t)
}

func (lm *loggingMiddleware) GetTask(ctx context.Context, id string) (resp task.Task, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("task",
				slog.String("id", id),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("获取任务失败", args...)

			return
		}
		lm.logger.Info("获取任务成功完成", args...)
	}(time.Now())

	return lm.svc.GetTask(ctx, id)
}

func (lm *loggingMiddleware) ListTasks(ctx context.Context, offset, limit uint64) (resp task.TaskPage, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Uint64("offset", offset),
			slog.Uint64("limit", limit),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("列出任务失败", args...)

			return
		}
		lm.logger.Info("列出已成功完成的任务", args...)
	}(time.Now())

	return lm.svc.ListTasks(ctx, offset, limit)
}

func (lm *loggingMiddleware) UpdateTask(ctx context.Context, t task.Task) (resp task.Task, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("task",
				slog.String("name", resp.Name),
				slog.String("id", t.ID),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("更新任务失败", args...)

			return
		}
		lm.logger.Info("更新任务成功完成", args...)
	}(time.Now())

	return lm.svc.UpdateTask(ctx, t)
}

func (lm *loggingMiddleware) DeleteTask(ctx context.Context, id string) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("task",
				slog.String("id", id),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("删除任务失败", args...)

			return
		}
		lm.logger.Info("删除任务成功完成", args...)
	}(time.Now())

	return lm.svc.DeleteTask(ctx, id)
}

func (lm *loggingMiddleware) StartTask(ctx context.Context, id string) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("task",
				slog.String("id", id),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("启动任务失败", args...)

			return
		}
		lm.logger.Info("启动任务成功完成", args...)
	}(time.Now())

	return lm.svc.StartTask(ctx, id)
}

func (lm *loggingMiddleware) StopTask(ctx context.Context, id string) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("task",
				slog.String("id", id),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("停止任务失败", args...)

			return
		}
		lm.logger.Info("停止任务成功完成", args...)
	}(time.Now())

	return lm.svc.StopTask(ctx, id)
}

func (lm *loggingMiddleware) GetTaskMetrics(ctx context.Context, taskID string, offset, limit uint64) (resp manager.TaskMetricsPage, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("task",
				slog.String("id", taskID),
			),
			slog.Uint64("offset", offset),
			slog.Uint64("limit", limit),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("获取任务指标失败", args...)

			return
		}
		lm.logger.Info("获取成功完成的任务指标", args...)
	}(time.Now())

	return lm.svc.GetTaskMetrics(ctx, taskID, offset, limit)
}

func (lm *loggingMiddleware) GetPropletMetrics(ctx context.Context, propletID string, offset, limit uint64) (resp manager.PropletMetricsPage, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("proplet",
				slog.String("id", propletID),
			),
			slog.Uint64("offset", offset),
			slog.Uint64("limit", limit),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("获取proplet指标失败", args...)

			return
		}
		lm.logger.Info("获取proplet指标已成功完成", args...)
	}(time.Now())

	return lm.svc.GetPropletMetrics(ctx, propletID, offset, limit)
}

func (lm *loggingMiddleware) CreateWorkflow(ctx context.Context, tasks []task.Task) (resp []task.Task, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Int("task_count", len(tasks)),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("创建工作流程失败", args...)

			return
		}
		lm.logger.Info("创建工作流程成功完成", args...)
	}(time.Now())

	return lm.svc.CreateWorkflow(ctx, tasks)
}

func (lm *loggingMiddleware) CreateJob(ctx context.Context, name string, tasks []task.Task, executionMode string) (jobID string, resp []task.Task, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.String("job_name", name),
			slog.String("execution_mode", executionMode),
			slog.Int("task_count", len(tasks)),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("创建作业失败", args...)

			return
		}
		args = append(args, slog.String("job_id", jobID))
		lm.logger.Info("创建作业成功完成", args...)
	}(time.Now())

	return lm.svc.CreateJob(ctx, name, tasks, executionMode)
}

func (lm *loggingMiddleware) GetJob(ctx context.Context, jobID string) (resp []task.Task, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.String("job_id", jobID),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("获取作业失败", args...)

			return
		}
		args = append(args, slog.Int("task_count", len(resp)))
		lm.logger.Info("成功完成工作", args...)
	}(time.Now())

	return lm.svc.GetJob(ctx, jobID)
}

func (lm *loggingMiddleware) ListJobs(ctx context.Context, offset, limit uint64) (resp manager.JobPage, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Uint64("offset", offset),
			slog.Uint64("limit", limit),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("列出失败的作业", args...)

			return
		}
		args = append(args, slog.Int("job_count", len(resp.Jobs)), slog.Uint64("total", resp.Total))
		lm.logger.Info("列出已成功完成的作业", args...)
	}(time.Now())

	return lm.svc.ListJobs(ctx, offset, limit)
}

func (lm *loggingMiddleware) StartJob(ctx context.Context, jobID string) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.String("job_id", jobID),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("启动作业失败", args...)

			return
		}
		lm.logger.Info("启动作业成功完成", args...)
	}(time.Now())

	return lm.svc.StartJob(ctx, jobID)
}

func (lm *loggingMiddleware) StopJob(ctx context.Context, jobID string) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.String("job_id", jobID),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("停止作业失败", args...)

			return
		}
		lm.logger.Info("停止作业成功完成", args...)
	}(time.Now())

	return lm.svc.StopJob(ctx, jobID)
}

func (lm *loggingMiddleware) GetTaskResults(ctx context.Context, taskID string) (resp any, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("task",
				slog.String("id", taskID),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("获取任务结果失败", args...)

			return
		}
		lm.logger.Info("获取任务结果成功完成", args...)
	}(time.Now())

	return lm.svc.GetTaskResults(ctx, taskID)
}

func (lm *loggingMiddleware) GetParentResults(ctx context.Context, taskID string) (resp map[string]any, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Group("task",
				slog.String("id", taskID),
			),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("获取父结果失败", args...)

			return
		}
		lm.logger.Info("成功完成获取家长结果", args...)
	}(time.Now())

	return lm.svc.GetParentResults(ctx, taskID)
}

func (lm *loggingMiddleware) Subscribe(ctx context.Context) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("订阅 MQTT 主题失败", args...)

			return
		}
		lm.logger.Info("订阅 MQTT 主题成功完成", args...)
	}(time.Now())

	return lm.svc.Subscribe(ctx)
}

func (lm *loggingMiddleware) ConfigureExperiment(ctx context.Context, config manager.ExperimentConfig) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.String("experiment_id", config.ExperimentID),
			slog.String("round_id", config.RoundID),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("配置实验失败", args...)

			return
		}
		lm.logger.Info("配置实验成功完成", args...)
	}(time.Now())

	return lm.svc.ConfigureExperiment(ctx, config)
}

func (lm *loggingMiddleware) GetFLTask(ctx context.Context, roundID, propletID string) (resp manager.FLTask, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.String("round_id", roundID),
			slog.String("proplet_id", propletID),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("获取 FL 任务失败", args...)

			return
		}
		lm.logger.Info("成功完成FL任务", args...)
	}(time.Now())

	return lm.svc.GetFLTask(ctx, roundID, propletID)
}

func (lm *loggingMiddleware) PostFLUpdate(ctx context.Context, update manager.FLUpdate) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.String("round_id", update.RoundID),
			slog.String("proplet_id", update.PropletID),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("FL后更新失败", args...)

			return
		}
		lm.logger.Info("FL后更新成功完成", args...)
	}(time.Now())

	return lm.svc.PostFLUpdate(ctx, update)
}

func (lm *loggingMiddleware) PostFLUpdateCBOR(ctx context.Context, updateData []byte) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.Int("data_size", len(updateData)),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("FL 更新后 CBOR 失败", args...)

			return
		}
		lm.logger.Info("FL 更新后 CBOR 成功完成", args...)
	}(time.Now())

	return lm.svc.PostFLUpdateCBOR(ctx, updateData)
}

func (lm *loggingMiddleware) GetRoundStatus(ctx context.Context, roundID string) (resp manager.RoundStatus, err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
			slog.String("round_id", roundID),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("获取回合状态失败", args...)

			return
		}
		lm.logger.Info("获取回合状态已成功完成", args...)
	}(time.Now())

	return lm.svc.GetRoundStatus(ctx, roundID)
}

func (lm *loggingMiddleware) Shutdown(ctx context.Context) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("关机失败", args...)

			return
		}
		lm.logger.Info("关机成功完成", args...)
	}(time.Now())

	return lm.svc.Shutdown(ctx)
}

func (lm *loggingMiddleware) RecoverInterruptedTasks(ctx context.Context) (err error) {
	defer func(begin time.Time) {
		args := []any{
			slog.String("duration", time.Since(begin).String()),
		}
		if err != nil {
			args = append(args, slog.Any("error", err))
			lm.logger.Warn("恢复中断的任务失败", args...)

			return
		}
		lm.logger.Info("恢复已成功完成的中断任务", args...)
	}(time.Now())

	return lm.svc.RecoverInterruptedTasks(ctx)
}
