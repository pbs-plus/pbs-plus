package agent

import (
	"strings"
	"sync"
)

var (
	wakeMu      sync.Mutex
	wakeHolders = make(map[string]struct{})
)

func acquireWakeLock(key string) {
	wakeMu.Lock()
	defer wakeMu.Unlock()

	if _, ok := wakeHolders[key]; ok {
		return
	}
	first := len(wakeHolders) == 0
	wakeHolders[key] = struct{}{}
	if first {
		enableWakeLockSystem()
	}
}

func releaseWakeLock(key string) {
	wakeMu.Lock()
	defer wakeMu.Unlock()

	if _, ok := wakeHolders[key]; !ok {
		return
	}
	delete(wakeHolders, key)
	if len(wakeHolders) == 0 {
		disableWakeLock()
	}
}

func releaseWakeLockPrefix(prefix string) {
	wakeMu.Lock()
	defer wakeMu.Unlock()

	if len(wakeHolders) == 0 {
		return
	}
	for key := range wakeHolders {
		if strings.HasPrefix(key, prefix) {
			delete(wakeHolders, key)
		}
	}
	if len(wakeHolders) == 0 {
		disableWakeLock()
	}
}

func wakeLockHeld() int {
	wakeMu.Lock()
	defer wakeMu.Unlock()

	return len(wakeHolders)
}
