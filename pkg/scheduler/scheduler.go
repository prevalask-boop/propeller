package scheduler

import (
	"errors"

	"github.com/absmach/propeller/pkg/proplet"
	"github.com/absmach/propeller/pkg/task"
)

var (
	ErrNoProplet    = errors.New("没有提供推进剂")
	ErrDeadProplers = errors.New("所有的proplets都死了")
)

type Scheduler interface {
	SelectProplet(t task.Task, proplets []proplet.Proplet) (proplet.Proplet, error)
}
