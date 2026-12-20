# Gradle multi-project build

This repository includes the **Gradle Wrapper** (`gradlew`, `gradlew.bat`, `gradle/wrapper/*`); no global `gradle` command is needed.

## Structure and configuration

The [root build](../build.gradle) configures Java 21, Spring Boot 3.5.0 and JUnit Platform. The [wrapper](../gradle/wrapper/gradle-wrapper.properties) selects Gradle 9.8.0.

| Module | Artifact |
|---|---|
| common-library | Shared Java library for workers, models and tracing |
| StarterService | Executable application with the console, HTTP endpoints and Kafka listeners |
| DataValidatorWorker | Executable DMN and schema validation worker |
| DataTransformerWorker | Executable JSLT worker |
| MailNotificationWorker | Executable SMTP worker |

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

The release task depends on `bootJar`. The snapshot task copies that archive into `StarterService/build/libs/snapshots/` and appends `-SNAPSHOT` to the filename. Run `./gradlew clean test` separately to verify the project.

## Verify a Boot JAR

```bash
jar tf StarterService/build/libs/StarterService-1.0.0.jar | grep '^BOOT-INF/'
unzip -p StarterService/build/libs/StarterService-1.0.0.jar META-INF/MANIFEST.MF
java -jar StarterService/build/libs/StarterService-1.0.0.jar
```

Typical Spring Boot executable layout is `BOOT-INF/classes/` and `BOOT-INF/lib/`, with `Main-Class` referencing Spring Boot's launcher and `Start-Class` pointing at `StarterServiceApplication`.

If you experience a Gradle error, run `./gradlew :StarterService:buildRelease --stacktrace` or `--warning-mode all`. Gradle 9 deprecation notices are distinct from task failures.
