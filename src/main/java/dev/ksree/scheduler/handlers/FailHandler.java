package dev.ksree.scheduler.handlers;

import dev.ksree.scheduler.Job;
import dev.ksree.scheduler.JobHandler;
import org.springframework.stereotype.Component;

/** Always throws. Used to test retries and the DEAD transition. */
@Component
public class FailHandler implements JobHandler {
    public String type() { return "fail"; }

    public void handle(Job job) {
        throw new IllegalStateException("intentional failure, attempt " + job.attempts());
    }
}
