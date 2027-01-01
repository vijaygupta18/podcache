package podcache;

import java.nio.charset.StandardCharsets;
import java.util.function.Function;

/** Turns values into bytes and back. Wrap your JSON library in one of these. */
public interface Codec<T> {
    byte[] encode(T value);

    T decode(byte[] data);

    Codec<byte[]> BYTES = of(b -> b, b -> b);

    Codec<String> STRING = of(
            s -> s.getBytes(StandardCharsets.UTF_8),
            b -> new String(b, StandardCharsets.UTF_8));

    static <T> Codec<T> of(Function<T, byte[]> encode, Function<byte[], T> decode) {
        return new Codec<>() {
            @Override
            public byte[] encode(T value) {
                return encode.apply(value);
            }

            @Override
            public T decode(byte[] data) {
                return decode.apply(data);
            }
        };
    }
}
