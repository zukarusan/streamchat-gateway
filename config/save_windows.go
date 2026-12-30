//go:build windows

package config

import (
	"errors"
	"syscall"
)

const errorWriteProtect syscall.Errno = 19 // ERROR_WRITE_PROTECT

func isReadOnlyOS(err error) bool {
	return errors.Is(err, errorWriteProtect)
}
