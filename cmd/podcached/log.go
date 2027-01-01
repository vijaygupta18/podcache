package main

import (
	"log"
	"os"
)

const maxLogSize = 1 << 20

// detachOutput moves our output from the app's stderr to a file next to the
// socket. Otherwise whoever reads the app's output, such as a CI job or a shell
// pipe, would keep waiting for us after the app has ended.
func detachOutput(socket string) error {
	if os.Getenv("PODCACHE_LOG") == "stderr" {
		return nil
	}
	f, err := os.OpenFile(socket+".log", os.O_CREATE|os.O_WRONLY|os.O_TRUNC|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	// Replace the descriptor itself, so that crash reports end up there too.
	if err := redirect(int(f.Fd()), int(os.Stderr.Fd())); err != nil {
		f.Close()
		return err
	}
	log.SetOutput(&cappedLog{f: f})
	return nil
}

// cappedLog starts over when the file gets big. The log package calls Write from
// one goroutine at a time.
type cappedLog struct {
	f    *os.File
	size int
}

func (c *cappedLog) Write(p []byte) (int, error) {
	if c.size+len(p) > maxLogSize {
		if err := c.f.Truncate(0); err != nil {
			return 0, err
		}
		c.size = 0
	}
	n, err := c.f.Write(p)
	c.size += n
	return n, err
}
