package org.example.exception;

public class DataFormatException extends DataProcessException {
    public DataFormatException(String message) { super(message); }
    public DataFormatException(String message, Throwable cause) { super(message, cause); }
}