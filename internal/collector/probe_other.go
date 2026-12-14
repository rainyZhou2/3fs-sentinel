//go:build !linux

package collector

import "errors"

const directFlag = 0

func directBuffer(fd, size int) ([]byte, error) {
	return nil, errors.New("direct read probes require Linux")
}
