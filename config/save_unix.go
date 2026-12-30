//go:build !windows

package config

import (
	"errors"
	"syscall"
)

func isReadOnlyOS(err error) bool {
	return errors.Is(err, syscall.EROFS)
}
