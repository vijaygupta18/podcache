// Package resp implements the parts of the Redis wire format (RESP2) we use.
package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const (
	bufferSize = 16 << 10
	maxArgs    = 1 << 20
	maxDepth   = 8
)

// ErrProtocol means the peer sent bytes we cannot parse. The connection is no
// longer usable after it.
var ErrProtocol = errors.New("protocol error")

// Error is an error reply ("-ERR ...") sent by the other side.
type Error string

func (e Error) Error() string { return string(e) }

// Command is one request. An argument larger than the reader's limit is
// discarded, left nil, and flagged with Oversize, so the stream stays usable.
type Command struct {
	Args     [][]byte
	Oversize bool
}

// Reader parses requests and replies.
type Reader struct {
	br      *bufio.Reader
	maxBulk int64
}

// NewReader returns a Reader that keeps bulk strings of up to maxBulk bytes.
func NewReader(r io.Reader, maxBulk int64) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, bufferSize), maxBulk: maxBulk}
}

// Buffered reports how many bytes are already read but not parsed.
func (r *Reader) Buffered() int { return r.br.Buffered() }

// ReadCommand reads one request: a RESP array, or a plain text line.
func (r *Reader) ReadCommand() (Command, error) {
	var cmd Command
	line, err := r.readLine()
	if err != nil {
		return cmd, err
	}
	if len(line) == 0 {
		return cmd, nil
	}
	if line[0] != '*' {
		for _, f := range bytes.Fields(line) {
			cmd.Args = append(cmd.Args, bytes.Clone(f))
		}
		return cmd, nil
	}
	n, err := parseInt(line[1:])
	if err != nil || n > maxArgs {
		return cmd, fmt.Errorf("%w: bad array length", ErrProtocol)
	}
	if n <= 0 {
		return cmd, nil
	}
	cmd.Args = make([][]byte, 0, min(n, 64))
	for i := int64(0); i < n; i++ {
		head, err := r.readLine()
		if err != nil {
			return cmd, unexpected(err)
		}
		if len(head) == 0 || head[0] != '$' {
			return cmd, fmt.Errorf("%w: expected a bulk string", ErrProtocol)
		}
		size, err := parseInt(head[1:])
		if err != nil || size < 0 {
			return cmd, fmt.Errorf("%w: bad bulk length", ErrProtocol)
		}
		if size > r.maxBulk {
			if _, err := io.CopyN(io.Discard, r.br, size); err != nil {
				return cmd, unexpected(err)
			}
			if err := r.readCRLF(); err != nil {
				return cmd, err
			}
			cmd.Args = append(cmd.Args, nil)
			cmd.Oversize = true
			continue
		}
		arg, err := r.readBulkBody(size)
		if err != nil {
			return cmd, err
		}
		cmd.Args = append(cmd.Args, arg)
	}
	return cmd, nil
}

// ReadReply reads one reply. The result is a string (simple string), []byte
// (bulk), int64, []any (array) or nil. Top-level error replies come back as an
// Error; inside an array they are elements.
func (r *Reader) ReadReply() (any, error) {
	v, err := r.readValue(0)
	if err != nil {
		return nil, err
	}
	if e, ok := v.(Error); ok {
		return nil, e
	}
	return v, nil
}

func (r *Reader) readValue(depth int) (any, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("%w: reply nested too deeply", ErrProtocol)
	}
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, fmt.Errorf("%w: empty reply", ErrProtocol)
	}
	switch line[0] {
	case '+':
		return string(line[1:]), nil
	case '-':
		return Error(line[1:]), nil
	case ':':
		n, err := parseInt(line[1:])
		if err != nil {
			return nil, fmt.Errorf("%w: bad integer", ErrProtocol)
		}
		return n, nil
	case '$':
		n, err := parseInt(line[1:])
		if err != nil || n > r.maxBulk {
			return nil, fmt.Errorf("%w: bad bulk length", ErrProtocol)
		}
		if n < 0 {
			return nil, nil
		}
		return r.readBulkBody(n)
	case '*':
		n, err := parseInt(line[1:])
		if err != nil || n > maxArgs {
			return nil, fmt.Errorf("%w: bad array length", ErrProtocol)
		}
		if n < 0 {
			return nil, nil
		}
		out := make([]any, 0, min(n, 64))
		for i := int64(0); i < n; i++ {
			v, err := r.readValue(depth + 1)
			if err != nil {
				return nil, unexpected(err)
			}
			out = append(out, v)
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: unknown reply type", ErrProtocol)
}

// readLine returns a line without CRLF. It is only valid until the next read.
func (r *Reader) readLine() ([]byte, error) {
	line, err := r.br.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return nil, fmt.Errorf("%w: line too long", ErrProtocol)
		}
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return bytes.TrimSuffix(line[:len(line)-1], []byte{'\r'}), nil
}

func (r *Reader) readBulkBody(n int64) ([]byte, error) {
	b := make([]byte, n)
	if _, err := io.ReadFull(r.br, b); err != nil {
		return nil, unexpected(err)
	}
	return b, r.readCRLF()
}

func (r *Reader) readCRLF() error {
	var b [2]byte
	if _, err := io.ReadFull(r.br, b[:]); err != nil {
		return unexpected(err)
	}
	if b != [2]byte{'\r', '\n'} {
		return fmt.Errorf("%w: missing line ending", ErrProtocol)
	}
	return nil
}

func parseInt(b []byte) (int64, error) { return strconv.ParseInt(string(b), 10, 64) }

func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// Writer writes requests and replies. Errors are sticky and show up in Flush.
type Writer struct{ bw *bufio.Writer }

// NewWriter returns a buffered Writer.
func NewWriter(w io.Writer) *Writer { return &Writer{bw: bufio.NewWriterSize(w, bufferSize)} }

// Flush sends everything buffered so far.
func (w *Writer) Flush() error { return w.bw.Flush() }

// Simple writes "+text".
func (w *Writer) Simple(text string) { w.line('+', text) }

// Error writes "-text". Line breaks are removed so they cannot split the reply.
func (w *Writer) Error(text string) {
	w.line('-', strings.NewReplacer("\r", " ", "\n", " ").Replace(text))
}

// Int writes ":n".
func (w *Writer) Int(n int64) { w.line(':', strconv.FormatInt(n, 10)) }

// Nil writes a missing value.
func (w *Writer) Nil() { w.line('$', "-1") }

// Array writes an array header; n values must follow.
func (w *Writer) Array(n int) { w.line('*', strconv.Itoa(n)) }

// Bulk writes a binary-safe string.
func (w *Writer) Bulk(b []byte) {
	w.line('$', strconv.Itoa(len(b)))
	_, _ = w.bw.Write(b)
	_, _ = w.bw.WriteString("\r\n")
}

// Command writes a request.
func (w *Writer) Command(args ...[]byte) {
	w.Array(len(args))
	for _, a := range args {
		w.Bulk(a)
	}
}

func (w *Writer) line(kind byte, text string) {
	_ = w.bw.WriteByte(kind)
	_, _ = w.bw.WriteString(text)
	_, _ = w.bw.WriteString("\r\n")
}
