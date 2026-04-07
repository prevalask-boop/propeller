package manager

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/absmach/propeller/pkg/cron"
	"github.com/absmach/propeller/pkg/scheduler"
	"github.com/absmach/propeller/pkg/storage"
	"github.com/absmach/propeller/pkg/task"
)

const defaultCronCheckInterval = time.Minute

// CronScheduler defines the behavior for managing cron-based task scheduling.
type CronScheduler interface {
	Start(ctx context.Context) error
	Stop()
	ScheduleTask(ctx context.Context, taskID string) error
	UnscheduleTask(ctx context.Context, taskID string) error
}

type cronScheduler struct {
	tasksDB       storage.TaskRepository
	service       Service
	logger        *slog.Logger
	checkInterval time.Duration
	stopChan      chan struct{}
}

func NewCronScheduler(tasksDB storage.TaskRepository, service Service, logger *slog.Logger) CronScheduler {
	return &cronScheduler{
		tasksDB:       tasksDB,
		service:       service,
		logger:        logger,
		checkInterval: defaultCronCheckInterval,
		stopChan:      make(chan struct{}),
	}
}

func (cs *cronScheduler) Start(ctx context.Context) error {
	if err := cs.loadScheduledTasks(ctx); err != nil {
		cs.logger.Warn("无法从存储加载计划任务", slog.String("error", err.Error()))
	}

	ticker := time.NewTicker(cs.checkInterval)
	defer ticker.Stop()

	cs.logger.Info("cron 调度程序已启动", slog.Duration("check_interval", cs.checkInterval))

	for {
		select {
		case <-ctx.Done():
			cs.logger.Info("cron 调度程序停止")

			return ctx.Err()
		case <-cs.stopChan:
			cs.logger.Info("cron 调度程序已停止")

			return nil
		case <-ticker.C:
			if err := cs.processScheduledTasks(ctx); err != nil {
				cs.logger.Error("处理计划任务时出错", slog.String("error", err.Error()))
			}
		}
	}
}

func (cs *cronScheduler) Stop() {
	close(cs.stopChan)
}

func (cs *cronScheduler) ScheduleTask(ctx context.Context, taskID string) error {
	t, err := cs.tasksDB.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("获取任务失败：%w", err)
	}

	if t.Schedule == "" {
		return nil
	}

	return cs.updateNextRun(ctx, t)
}

func (cs *cronScheduler) UnscheduleTask(ctx context.Context, taskID string) error {
	t, err := cs.tasksDB.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("获取任务失败：%w", err)
	}

	t.Schedule = ""
	t.NextRun = time.Time{}

	if err := cs.tasksDB.Update(ctx, t); err != nil {
		return fmt.Errorf("无法取消计划任务：%w", err)
	}

	return nil
}

func (cs *cronScheduler) listAllTasks(ctx context.Context) ([]task.Task, error) {
	const pageSize uint64 = 100
	var allTasks []task.Task
	var offset uint64

	for {
		tasks, total, err := cs.tasksDB.List(ctx, offset, pageSize)
		if err != nil {
			return nil, err
		}
		allTasks = append(allTasks, tasks...)
		offset += uint64(len(tasks))
		if offset >= total || len(tasks) == 0 {
			break
		}
	}

	return allTasks, nil
}

func (cs *cronScheduler) processScheduledTasks(ctx context.Context) error {
	tasks, err := cs.listAllTasks(ctx)
	if err != nil {
		return fmt.Errorf("未完成订单任务：%w", err)
	}

	now := time.Now()
	var dueTasks []task.Task
	for i := range tasks {
		t := tasks[i]
		if t.Schedule != "" && !t.NextRun.IsZero() && !t.NextRun.After(now) {
			dueTasks = append(dueTasks, t)
		}
	}

	dueTasks = scheduler.GetReadyTasksByPriority(dueTasks)

	for i := range dueTasks {
		t := dueTasks[i]

		if err := cs.triggerScheduledTask(ctx, t); err != nil {
			cs.logger.Error("触发定时任务失败",
				slog.String("task_id", t.ID),
				slog.String("error", err.Error()))

			continue
		}

		if t.IsRecurring {
			if err := cs.updateNextRun(ctx, t); err != nil {
				cs.logger.Error("无法更新下次运行",
					slog.String("task_id", t.ID),
					slog.String("error", err.Error()))
			}
		} else {
			t.Schedule = ""
			t.NextRun = time.Time{}
			if err := cs.tasksDB.Update(ctx, t); err != nil {
				cs.logger.Error("未能清除一次性任务的时间表",
					slog.String("task_id", t.ID),
					slog.String("error", err.Error()))
			}
		}
	}

	return nil
}

func (cs *cronScheduler) triggerScheduledTask(ctx context.Context, t task.Task) error {
	cs.logger.Info("触发计划任务",
		slog.String("task_id", t.ID),
		slog.String("name", t.Name))

	if err := cs.service.StartTask(ctx, t.ID); err != nil {
		return fmt.Errorf("无法启动计划任务：%w", err)
	}

	return nil
}

func (cs *cronScheduler) updateNextRun(ctx context.Context, t task.Task) error {
	schedule, err := cron.ParseCronExpression(t.Schedule)
	if err != nil {
		return fmt.Errorf("无法解析 cron 表达式：%w", err)
	}

	timezone := t.Timezone
	if timezone == "" {
		timezone = "UTC"
	}

	now := time.Now()
	nextRun := cron.CalculateNextRun(schedule, now, timezone)

	t.NextRun = nextRun
	t.UpdatedAt = time.Now()

	if err := cs.tasksDB.Update(ctx, t); err != nil {
		return fmt.Errorf("下次运行更新任务失败：%w", err)
	}

	cs.logger.Debug("更新了计划任务的下次运行",
		slog.String("task_id", t.ID),
		slog.Time("next_run", nextRun))

	return nil
}

func (cs *cronScheduler) loadScheduledTasks(ctx context.Context) error {
	tasks, err := cs.listAllTasks(ctx)
	if err != nil {
		return fmt.Errorf("未完成订单任务：%w", err)
	}

	loadedCount := 0
	for i := range tasks {
		t := tasks[i]

		if t.Schedule == "" {
			continue
		}

		now := time.Now()
		if t.NextRun.IsZero() || t.NextRun.Before(now) {
			if err := cs.updateNextRun(ctx, t); err != nil {
				cs.logger.Warn("无法更新加载时计划任务的下一次运行",
					slog.String("task_id", t.ID),
					slog.String("error", err.Error()))

				continue
			}
			loadedCount++
		} else {
			loadedCount++
		}
	}

	if loadedCount > 0 {
		cs.logger.Info("从存储加载计划任务",
			slog.Int("count", loadedCount))
	}

	return nil
}
