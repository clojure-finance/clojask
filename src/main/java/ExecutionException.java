package com.clojask.exception;

public class ExecutionException extends Exception {

    public ExecutionException(String s) {
        super("Execution Error: " + s);
    }

    public ExecutionException(String s, Throwable err) {
        super("Execution Error: " + s, err);
    }
}
