package com.yogish.camunda.flowstudio;

import java.util.Comparator;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class WorkerCatalogController {
    private final WorkerCatalogProperties catalog;
    public WorkerCatalogController(WorkerCatalogProperties catalog) { this.catalog = catalog; }
    @GetMapping("/api/workers")
    public List<WorkerCatalogProperties.Worker> workers() {
        return catalog.workers().stream().sorted(Comparator.comparing(WorkerCatalogProperties.Worker::jobType)).toList();
    }
}
