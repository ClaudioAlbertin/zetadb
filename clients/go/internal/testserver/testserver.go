// Package testserver builds the commands for the server processes the tests
// run against, so that none outlives its test process, and gives them their
// addresses.
package testserver

import "os/exec"

// guard becomes the server, leaving behind a helper that kills it once
// standard input closes. The system closes it however the test process ends,
// also where no cleanup runs: after a timeout, a panic or a kill.
const guard = `exec 3<&0; (cat <&3; kill -9 $$) >/dev/null 2>&1 & exec "$0" "$@" 3<&-`

// Command is exec.Command for a server.
func Command(bin string, args ...string) *exec.Cmd {
	cmd := exec.Command("/bin/sh", append([]string{"-c", guard, bin}, args...)...)
	// Never written to: it is open for as long as this process holds it.
	if _, err := cmd.StdinPipe(); err != nil {
		panic(err) // only if Stdin were already set
	}
	return cmd
}
