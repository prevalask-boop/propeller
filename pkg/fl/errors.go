package fl

import "errors"

var (
	ErrNoUpdates = errors.New("没有提供聚合更新")
	ErrOverflow  = errors.New("聚合期间样本计数溢出")
)
