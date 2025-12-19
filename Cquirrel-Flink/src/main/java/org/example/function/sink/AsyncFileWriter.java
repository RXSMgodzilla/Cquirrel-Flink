package org.example.function.sink;

import org.example.constant.FilePathConstants;
import java.io.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

public class AsyncFileWriter implements Serializable {
    private final BlockingQueue<String> dataQueue;
    private final String outputFilePath;
    private final AtomicBoolean isRunning;
    private Thread writerThread;
    private PrintWriter printWriter;

    private static final String HEADER = "l_orderkey, o_orderdate, o_shippriority, revenue";

    private AsyncFileWriter() {
        this.dataQueue = new LinkedBlockingQueue<>(10000);
        this.outputFilePath = FilePathConstants.OUTPUT_FILE_PATH;
        this.isRunning = new AtomicBoolean(false);
    }

    public static AsyncFileWriter create() {
        return new AsyncFileWriter();
    }

    public synchronized void start() throws IOException {
        if (isRunning.get()) return;
        
        printWriter = new PrintWriter(new FileWriter(outputFilePath, false));
        printWriter.println(HEADER);
        printWriter.flush();

        isRunning.set(true);
        writerThread = new Thread(this::writeLoop, "AsyncWriter");
        writerThread.start();
    }

    public void enqueue(String data) {
        if (isRunning.get()) {
            try {
                dataQueue.put(data);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public void stop() {
        if (!isRunning.get()) return;
        isRunning.set(false);
        if (writerThread != null) writerThread.interrupt();
        if (printWriter != null) {
            printWriter.flush();
            printWriter.close();
        }
    }

    private void writeLoop() {
        while (isRunning.get() || !dataQueue.isEmpty()) {
            try {
                String data = dataQueue.poll();
                if (data != null) {
                    printWriter.println(data);
                    if (dataQueue.size() % 100 == 0) printWriter.flush();
                } else {
                    Thread.sleep(10);
                }
            } catch (Exception e) {
                // Ignore
            }
        }
        if (printWriter != null) printWriter.flush();
    }
}