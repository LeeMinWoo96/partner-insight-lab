package lab.insight.generator;

import java.util.concurrent.ThreadLocalRandom;

/**
 * 메시지 크기 실험(O8)용 채움 문자열. 1MiB 무작위 영숫자 버퍼에서 무작위 위치를 잘라 쓴다.
 * 메시지마다 새로 만들면 생성기 CPU 가 병목이 되므로 미리 만든 버퍼를 재사용한다.
 */
final class Padding {
    private static final char[] ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789".toCharArray();
    private static final int SIZE = 1 << 20;
    private static final String BUFFER;

    static {
        char[] c = new char[SIZE];
        ThreadLocalRandom r = ThreadLocalRandom.current();
        for (int i = 0; i < SIZE; i++) c[i] = ALPHABET[r.nextInt(ALPHABET.length)];
        BUFFER = new String(c);
    }

    private Padding() {}

    static String of(int len) {
        if (len <= 0) return null;
        len = Math.min(len, SIZE);
        int off = ThreadLocalRandom.current().nextInt(SIZE - len + 1);
        return BUFFER.substring(off, off + len);
    }
}
