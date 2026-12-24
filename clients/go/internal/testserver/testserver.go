// Package testserver starts the server processes the tests run against, so
// that none outlives its test process.
package testserver

import (
	"fmt"
	"io"
	"os/exec"
	"sync"
)

// watch reads "pid binary" lines until its input closes, which is when the
// test process is gone, and then kills those still running that binary: a
// process id may have been given out again since.
const watch = `
list=
while read -r line; do list="$list$line
"; done
printf %s "$list" | while read -r pid bin; do
	case "$(ps -p "$pid" -o command=)" in "$bin "*) kill -9 "$pid" ;; esac
done`

var watcher = sync.OnceValues(func() (io.Writer, error) {
	cmd := exec.Command("/bin/sh", "-c", watch)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	return in, cmd.Start()
})

// Start starts cmd, and has it killed should this process end first. A
// test's cleanup does not run after a timeout, a panic or a kill.
func Start(cmd *exec.Cmd) error {
	in, err := watcher()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	_, err = fmt.Fprintln(in, cmd.Process.Pid, cmd.Args[0])
	return err
}
