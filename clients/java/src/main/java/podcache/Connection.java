package podcache;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * One connection to the daemon, used by one thread at a time. Blocking Unix socket
 * channels have no timeouts in Java, so this uses a selector to get them.
 */
final class Connection implements AutoCloseable {
    private static final byte[] CRLF = {'\r', '\n'};
    private static final int MAX_LINE = 64 * 1024;

    private final SocketChannel channel;
    private final Selector selector;
    private final SelectionKey key;
    private final ByteBuffer in = ByteBuffer.allocate(16 * 1024).flip();
    private long deadline;

    /** True once it has been taken from the idle pool. */
    boolean reused;

    Connection(Path path) throws IOException {
        channel = SocketChannel.open(StandardProtocolFamily.UNIX);
        Selector opened = null;
        try {
            channel.connect(UnixDomainSocketAddress.of(path));
            channel.configureBlocking(false);
            opened = Selector.open();
            key = channel.register(opened, SelectionKey.OP_READ);
        } catch (IOException | RuntimeException e) {
            channel.close();
            if (opened != null) {
                opened.close();
            }
            throw e;
        }
        selector = opened;
    }

    /**
     * Sends a command and returns the reply: String, byte[], Long, List or null.
     * After any IOException the connection must be closed.
     */
    Object call(List<byte[]> args, Duration timeout) throws IOException {
        deadline = System.nanoTime() + timeout.toNanos();
        ByteBuffer out = encode(args);
        while (out.hasRemaining()) {
            if (channel.write(out) == 0) {
                await(SelectionKey.OP_WRITE);
            }
        }
        return readReply();
    }

    private static ByteBuffer encode(List<byte[]> args) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(256);
        out.writeBytes(ascii("*" + args.size() + "\r\n"));
        for (byte[] arg : args) {
            out.writeBytes(ascii("$" + arg.length + "\r\n"));
            out.writeBytes(arg);
            out.writeBytes(CRLF);
        }
        return ByteBuffer.wrap(out.toByteArray());
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    private Object readReply() throws IOException {
        String line = readLine();
        if (line.isEmpty()) {
            throw new IOException("unexpected reply from the daemon");
        }
        String rest = line.substring(1);
        switch (line.charAt(0)) {
            case '+':
                return rest;
            case '-':
                throw new PodCacheException.Server(rest);
            case ':':
                return number(rest);
            case '$': {
                int size = Math.toIntExact(number(rest));
                if (size < 0) {
                    return null;
                }
                byte[] data = readBytes(size);
                readBytes(2);
                return data;
            }
            case '*': {
                long count = number(rest);
                List<Object> items = new ArrayList<>();
                for (long i = 0; i < count; i++) {
                    items.add(readReply());
                }
                return items;
            }
            default:
                throw new IOException("unexpected reply from the daemon");
        }
    }

    private static long number(String text) throws IOException {
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException e) {
            throw new IOException("unexpected reply from the daemon", e);
        }
    }

    private String readLine() throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream(32);
        for (;;) {
            if (!in.hasRemaining()) {
                fill();
            }
            byte b = in.get();
            if (b == '\n') {
                String text = line.toString(StandardCharsets.UTF_8);
                return text.endsWith("\r") ? text.substring(0, text.length() - 1) : text;
            }
            line.write(b);
            if (line.size() > MAX_LINE) {
                throw new IOException("unexpected reply from the daemon");
            }
        }
    }

    private byte[] readBytes(int size) throws IOException {
        byte[] data = new byte[size];
        int done = 0;
        while (done < size) {
            if (!in.hasRemaining()) {
                fill();
            }
            int n = Math.min(in.remaining(), size - done);
            in.get(data, done, n);
            done += n;
        }
        return data;
    }

    /** Reads at least one byte into the empty buffer. */
    private void fill() throws IOException {
        in.clear();
        try {
            int n;
            while ((n = channel.read(in)) == 0) {
                await(SelectionKey.OP_READ);
            }
            if (n < 0) {
                throw new EOFException("connection closed");
            }
        } finally {
            in.flip();
        }
    }

    private void await(int operation) throws IOException {
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            throw new SocketTimeoutException("timed out");
        }
        key.interestOps(operation);
        selector.select(left / 1_000_000 + 1);
        selector.selectedKeys().clear();
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("interrupted");
        }
    }

    @Override
    public void close() {
        try {
            channel.close();
        } catch (IOException ignored) {
            // nothing useful to do
        }
        try {
            selector.close(); // also finishes closing the channel
        } catch (IOException ignored) {
            // nothing useful to do
        }
    }
}
