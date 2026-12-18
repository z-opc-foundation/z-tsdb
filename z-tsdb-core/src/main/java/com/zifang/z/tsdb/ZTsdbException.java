package com.zifang.z.tsdb;

public class ZTsdbException extends RuntimeException {
    public ZTsdbException(String message) {
        super(message);
    }

    public ZTsdbException(String message, Throwable cause) {
        super(message, cause);
    }
}
