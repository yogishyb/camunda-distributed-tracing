# Gradle multi-project build

This repository includes the **Gradle Wrapper** (`gradlew`, `gradlew.bat`, `gradle/wrapper/*`); no global `gradle` command is needed.

## Structure and configuration

```text
camunda-distributed-tracing/
├── settings.gradle             # includes StarterService
├── build.gradle                # shared configuration and packaging tasks
├── gradlew                     # macOS/Linux wrapper
├── gradle/wrapper/             # pinned Gradle distribution
├── StarterService/
│   ├── build.gradle            # Spring Boot application and OTel dependencies
│   └── src/main/java/...
└── Infrastructure/             # Docker Compose + Collector + index template
```

The root build uses Java 21 toolchains, Maven Central, JUnit 6.0.0, and declares Spring Boot Gradle plugin version 3.5.0. `StarterService` applies Spring Boot, adds the web starter, and OpenTelemetry API/SDK/OTLP exporter. Its build file currently declares **both** an `enforcedPlatform` and a `platform` for the same OTel BOM 1.47.0; consider simplifying to one after resolving desired dependency version precedence.

## Commands

Run at repository root:

```bash
./gradlew --version
./gradlew projects
./gradlew :StarterService:bootRun
./gradlew :StarterService:bootJar
./gradlew :StarterService:test

# Custom BootJar tasks defined at the root (packaging only)
./gradlew :StarterService:clean :StarterService:buildSnapshot
./gradlew :StarterService:clean :StarterService:buildRelease
./gradlew :StarterService:clean :StarterService:buildSnapshot :StarterService:buildRelease

# All modules' normal Gradle lifecycle
./gradlew clean build
```

With root `version = '1.0.0'`, the custom tasks are configured to produce `StarterService-1.0.0-SNAPSHOT.jar` and `StarterService-1.0.0.jar` in `StarterService/build/libs/`.

**Caution:** Gradle's packaging tasks do not automatically delete old outputs. A JAR left over from a previous task may still be visible in `build/libs`; run `clean` when checking a single variant. The custom `buildSnapshot` and `buildRelease` task types are `BootJar`, not the standard `build` lifecycle; they package application classes but **do not run tests**.

## Verify a Boot JAR

```bash
jar tf StarterService/build/libs/StarterService-1.0.0.jar | grep '^BOOT-INF/'
unzip -p StarterService/build/libs/StarterService-1.0.0.jar META-INF/MANIFEST.MF
java -jar StarterService/build/libs/StarterService-1.0.0.jar
```

Typical Spring Boot executable layout is `BOOT-INF/classes/` and `BOOT-INF/lib/`, with `Main-Class` referencing Spring Boot's launcher and `Start-Class` pointing at `StarterServiceApplication`.

If you experience a Gradle error, run `./gradlew :StarterService:buildRelease --stacktrace` or `--warning-mode all`. Gradle 9 deprecation notices are distinct from task failures.
