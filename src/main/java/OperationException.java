package com.clojask.exception;

public class OperationException extends Exception {

    public OperationException(String s) {
        super("Failed in running operation: " + s);
    }

    public OperationException(String s, Throwable err) {
        super("Failed in running operation: " + s, err);
    }
}
