package dev.ksree.scheduler.handlers;

import dev.ksree.scheduler.Job;
import dev.ksree.scheduler.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class EchoHandler implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(EchoHandler.class);

    public String type() { return "echo"; }

    public void handle(Job job) {
        log.info("echo job {} payload={}", job.id(), job.payload());
    }
}
