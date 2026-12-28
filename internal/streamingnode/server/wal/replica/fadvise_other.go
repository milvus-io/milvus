//go:build !linux

package replica

import "os"

func releasePages(*os.File, int64) {}
