package org.example.function.sink;

public class AsyncFileWriterHandler {
    private static volatile AsyncFileWriter instance;

    public static AsyncFileWriter getInstance() {
        if (instance == null) {
            synchronized (AsyncFileWriterHandler.class) {
                if (instance == null) {
                    instance = AsyncFileWriter.create();
                }
            }
        }
        return instance;
    }
}