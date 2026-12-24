package replica

import (
	"os"

	"golang.org/x/sys/unix"
)

func releasePages(f *os.File, size int64) {
	_ = unix.Fadvise(int(f.Fd()), 0, size, unix.FADV_DONTNEED)
}
