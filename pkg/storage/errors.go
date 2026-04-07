package storage

import "errors"

var (
	ErrDBConnection    = errors.New("数据库连接错误")
	ErrDBQuery         = errors.New("数据库查询错误")
	ErrDBScan          = errors.New("数据库扫描错误")
	ErrMigration       = errors.New("数据库迁移错误")
	ErrCreate          = errors.New("创建错误")
	ErrUpdate          = errors.New("更新错误")
	ErrDelete          = errors.New("删除错误")
	ErrInvalidID       = errors.New("无效的身份证件")
	ErrTaskNotFound    = errors.New("未找到任务")
	ErrPropletNotFound = errors.New("未找到螺旋桨")
	ErrNotFound        = errors.New("未找到")
)
