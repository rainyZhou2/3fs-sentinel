package collector

import (
	"errors"

	"golang.org/x/sys/unix"
)

const directFlag = unix.O_DIRECT

func directBuffer(fd, size int) ([]byte, error) {
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil {
		return nil, err
	}
	if fs.Type != unix.FUSE_SUPER_MAGIC {
		return nil, errors.New("probe is not on a FUSE mount")
	}
	// Anonymous mappings supply page-aligned memory without retaining a Go heap buffer in flight.
	return unix.Mmap(-1, 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_SHARED)
}
