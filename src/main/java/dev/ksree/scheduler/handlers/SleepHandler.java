package dev.ksree.scheduler.handlers;

import dev.ksree.scheduler.Job;
import dev.ksree.scheduler.JobHandler;
import org.springframework.stereotype.Component;

/** Payload: {"ms": 500}. Useful for kill -9 tests in week 2. */
@Component
public class SleepHandler implements JobHandler {
    public String type() { return "sleep"; }

    public void handle(Job job) throws InterruptedException {
        Thread.sleep(job.payload().path("ms").asLong(100));
    }
}
