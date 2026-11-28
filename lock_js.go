//go:build js

package basalt

import "os"

// Browser (js/wasm) build: there is one process and no OS file locking, so the
// LOCK file is just created. The single-opener guarantee is not provided here.
func lockDir(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
}

func syncDir(dir string) error { return nil }
