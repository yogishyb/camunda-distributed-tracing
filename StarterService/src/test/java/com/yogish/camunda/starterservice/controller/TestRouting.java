package com.yogish.camunda.starterservice.controller;

import com.yogish.camunda.starterservice.config.MessageRouting;
import java.io.IOException;
import java.io.UncheckedIOException;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;

public final class TestRouting {
    private TestRouting() {}

    public static final MessageRouting ROUTES = localRoutes();

    private static MessageRouting localRoutes() {
        try {
            var environment = new StandardEnvironment();
            new YamlPropertySourceLoader().load("local", new ClassPathResource("application-local.yml"))
                    .forEach(environment.getPropertySources()::addFirst);
            return Binder.get(environment).bind("ingestion", MessageRouting.class).get();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
