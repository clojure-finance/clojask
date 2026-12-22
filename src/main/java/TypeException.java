package com.clojask.exception;

public class TypeException extends RuntimeException {

    public TypeException(String s) {
        super("Type assertion error: " + s);
    }

    public TypeException(String s, Throwable err) {
        super("Type assertion error: " + s, err);
    }
}
