package cli

import (
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/hashjoin/hammerdown/roll"
)

func isTerminal(f *os.File) bool {
	info, err := f.Stat()

	return err == nil && info.Mode()&os.ModeCharDevice != 0 && os.Getenv("TERM") != "dumb"
}

func progressText(p roll.Progress, total int, elapsed time.Duration) string {
	eta := "--"
	if p.Done > 0 {
		remaining := elapsed / time.Duration(p.Done) * time.Duration(total-p.Done)
		eta = remaining.Round(time.Second).String()
	}

	return fmt.Sprintf("Shards: %d/%d done, %d in flight, %d failed, ETA %s", p.Done, total, p.InFlight, p.Failed, eta)
}

// Keep worker logs on their own lines, with one live status line below them.
type progressWriter struct {
	mu   sync.Mutex
	out  io.Writer
	line string
}

func (p *progressWriter) clearLine() {
	if p.line != "" {
		_, _ = io.WriteString(p.out, "\r"+strings.Repeat(" ", len(p.line))+"\r")
	}
}

func (p *progressWriter) Write(data []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.clearLine()
	n, err := p.out.Write(data)
	if p.line != "" {
		_, _ = io.WriteString(p.out, p.line)
	}

	return n, err
}

func (p *progressWriter) update(line string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.clearLine()
	p.line = line
	_, _ = io.WriteString(p.out, line)
}

func startProgress(b *roll.Batch, total int, stderr *os.File) func() {
	if !isTerminal(stderr) {
		b.Log = log.New(stderr, "", logFlags)

		return func() {}
	}

	p := &progressWriter{out: stderr}
	b.Log = log.New(p, "", logFlags)
	start := time.Now()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				p.update("")

				return
			case now := <-ticker.C:
				p.update(progressText(b.Progress(), total, now.Sub(start)))
			}
		}
	}()

	return func() {
		close(stop)
		<-done
	}
}
