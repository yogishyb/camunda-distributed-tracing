package com.yogish.camunda.flowstudio;

import java.util.HashSet;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("flow.studio")
public record WorkerCatalogProperties(List<Worker> workers) {
    public record Worker(String jobType, String displayName, String description) {
        public Worker {
            if (jobType == null || jobType.isBlank() || !jobType.equals(jobType.strip())
                    || displayName == null || displayName.isBlank())
                throw new IllegalArgumentException("Worker job type and display name are required");
            description = description == null ? "" : description;
        }
    }
    public WorkerCatalogProperties {
        workers = workers == null ? List.of() : List.copyOf(workers);
        var seen = new HashSet<String>();
        for (var worker : workers)
            if (!seen.add(worker.jobType()))
                throw new IllegalArgumentException("Duplicate worker job type: " + worker.jobType());
    }
}
