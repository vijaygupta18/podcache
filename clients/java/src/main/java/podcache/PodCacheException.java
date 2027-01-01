package podcache;

/** Base class for cache errors. */
public class PodCacheException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    PodCacheException(String message, Throwable cause) {
        super(message, cause);
    }

    /** The running daemon was started with different options. */
    public static final class ConfigMismatch extends PodCacheException {
        private static final long serialVersionUID = 1L;

        ConfigMismatch(String message) {
            super(message, null);
        }
    }

    /** The daemon could not be reached. */
    public static final class Unavailable extends PodCacheException {
        private static final long serialVersionUID = 1L;

        Unavailable(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** The daemon rejected a command. */
    public static final class Server extends PodCacheException {
        private static final long serialVersionUID = 1L;

        Server(String message) {
            super(message, null);
        }
    }
}
