//go:build chaos && linux

package chaos

import (
	"fmt"
	"os"
	"strings"
	"syscall"
)

// resume sends SIGCONT to a process frozen by a stop point.
func (p *process) resume() {
	p.mu.Lock()
	cmd := p.cmd
	p.mu.Unlock()
	_ = cmd.Process.Signal(syscall.SIGCONT)
}

// frozen reports whether the process is stopped, from its state in
// /proc/<pid>/stat: the letter after the command name, "T" when stopped.
func (p *process) frozen() bool {
	p.mu.Lock()
	cmd := p.cmd
	p.mu.Unlock()
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", cmd.Process.Pid))
	if err != nil {
		return false
	}
	text := string(stat)
	end := strings.LastIndexByte(text, ')')
	return end >= 0 && end+2 < len(text) && text[end+2] == 'T'
}

func (p *process) logged(text string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return strings.Contains(p.logs.String(), text)
}
