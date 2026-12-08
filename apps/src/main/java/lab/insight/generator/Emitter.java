package lab.insight.generator;

/** 한 틱에 n 건을 발행한다. 스트림마다 한 스레드가 호출한다. */
interface Emitter extends AutoCloseable {
    void emit(int n) throws Exception;

    @Override
    default void close() throws Exception {}
}
