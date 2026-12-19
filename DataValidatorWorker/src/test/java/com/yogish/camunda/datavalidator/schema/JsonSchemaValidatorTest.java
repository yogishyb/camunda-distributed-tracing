package com.yogish.camunda.datavalidator.schema;

import com.yogish.camunda.common.exception.NonRetryableJobException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class JsonSchemaValidatorTest {
    private final JsonSchemaValidator validator = new JsonSchemaValidator();

    private static String fixture(String name) throws IOException {
        try (InputStream stream = JsonSchemaValidatorTest.class.getResourceAsStream("/" + name)) {
            assertNotNull(stream);
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    void validatesPaymentExample() throws IOException {
        assertDoesNotThrow(() -> validator.validate(fixture("valid-payment.json"),
                fixture("payment-request.schema.json")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"invalid-payment.json", "malformed-payment.json"})
    void rejectsInvalidPaymentExamples(String file) throws IOException {
        NonRetryableJobException failure = assertThrows(NonRetryableJobException.class,
                () -> validator.validate(fixture(file), fixture("payment-request.schema.json")));
        assertTrue(failure.getMessage().startsWith(file.startsWith("invalid")
                ? "JSON schema validation failed" : "Invalid JSON payload"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"a\":1,\"a\":2}", "{} {}", "", "{\"a\":NaN}"})
    void rejectsNonStrictJson(String payload) {
        assertThrows(NonRetryableJobException.class,
                () -> validator.validate(payload, "{\"type\":\"object\"}"));
    }

    @Test
    void rejectsInvalidSchema() {
        assertThrows(NonRetryableJobException.class,
                () -> validator.validate("{}", "{\"type\":\"bogus\"}"));
    }

    @Test
    void rejectsExternalReferences() {
        assertThrows(NonRetryableJobException.class,
                () -> validator.validate("{}", "{\"$ref\":\"https://example.com/schema\"}"));
    }

    @Test
    void validatesLocalReferences() {
        String schema = "{\"$defs\":{\"name\":{\"type\":\"string\"}},\"$ref\":\"#/$defs/name\"}";
        assertDoesNotThrow(() -> validator.validate("\"hello\"", schema));
        assertThrows(NonRetryableJobException.class, () -> validator.validate("1", schema));
    }

    @Test
    void assertsFormats() {
        NonRetryableJobException failure = assertThrows(NonRetryableJobException.class,
                () -> validator.validate("\"not-an-email\"", "{\"type\":\"string\",\"format\":\"email\"}"));
        assertTrue(failure.getMessage().contains("format"));
    }

    @Test
    void doesNotReuseSchemaWithSameId() {
        String first = "{\"$id\":\"urn:payment\",\"type\":\"string\"}";
        String second = "{\"$id\":\"urn:payment\",\"type\":\"number\"}";
        assertDoesNotThrow(() -> validator.validate("\"hello\"", first));
        assertDoesNotThrow(() -> validator.validate("123", second));
        assertThrows(NonRetryableJobException.class, () -> validator.validate("\"hello\"", second));
    }

    @Test
    void permitsLiteralRefPropertyNames() {
        assertDoesNotThrow(() -> validator.validate("{\"$ref\":\"example\"}",
                "{\"type\":\"object\",\"properties\":{\"$ref\":{\"type\":\"string\"}}}"));
    }

    @Test
    void rejectsUnsupportedSchemaType() {
        SchemaValidatorFactory factory = new SchemaValidatorFactory(validator);
        assertSame(validator, factory.getValidator("JSON"));
        assertThrows(NonRetryableJobException.class, () -> factory.getValidator("XML"));
    }
}
