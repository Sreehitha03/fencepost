package dev.ksree.scheduler;

/** Thrown when a submitted workflow graph is not a valid DAG. The API layer will map this to HTTP 400. */
public class InvalidDagException extends RuntimeException {
    public InvalidDagException(String message) {
        super(message);
    }
}
