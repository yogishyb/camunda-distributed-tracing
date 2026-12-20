package com.yogish.camunda.common.worker;

import com.yogish.camunda.common.exception.NonRetryableJobException;
import java.util.regex.Pattern;

public final class WorkerOutputResolver {
    private static final Pattern NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    private WorkerOutputResolver() {}

    public static String resolve(String configured, String jobType, String elementId) {
        if (configured != null && !configured.isBlank()) {
            String name = configured.strip();
            if (!NAME.matcher(name).matches()) {
                throw new NonRetryableJobException("Invalid workerOutputKeyName");
            }
            return name;
        }
        String generated = (jobType + "_" + elementId).replaceAll("[^A-Za-z0-9_]", "_");
        return NAME.matcher(generated).matches() ? generated : "_" + generated;
    }
}
