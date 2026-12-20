package com.yogish.camunda.flowgateway.error;

import com.yogish.camunda.flowgateway.service.InvalidWorkflowVersionException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

@Slf4j
@RestControllerAdvice
public class GatewayErrorAdvice extends ResponseEntityExceptionHandler {
    public record ApiError(String code, String message, boolean retryable, boolean outcomeUnknown, String detail) {}

    @ExceptionHandler(GatewayException.class)
    public ResponseEntity<Object> gateway(GatewayException failure) {
        return response(failure.code(), failure.detail());
    }

    @ExceptionHandler(InvalidWorkflowVersionException.class)
    public ResponseEntity<Object> invalidVersion(InvalidWorkflowVersionException failure) {
        return ResponseEntity.badRequest().body(new ApiError("INVALID_WORKFLOW_VERSION",
                "Workflow version must be a positive integer or LATEST", false, false, null));
    }

    @ExceptionHandler(DataIntegrityViolationException.class)
    public ResponseEntity<Object> conflict(DataIntegrityViolationException failure) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(new ApiError("CONFLICT",
                "Check the message definition, unique name and topic/group combination.", false, false, null));
    }

    @ExceptionHandler(DataAccessException.class)
    public ResponseEntity<Object> database(DataAccessException failure) {
        return response(FailureCode.DATABASE_UNAVAILABLE, null);
    }

    @ExceptionHandler(RuntimeException.class)
    public ResponseEntity<Object> unexpected(RuntimeException failure) {
        log.error("Unhandled gateway error ({})", failure.getClass().getSimpleName());
        return response(FailureCode.INTERNAL_ERROR, null);
    }

    @Override
    protected ResponseEntity<Object> handleExceptionInternal(Exception ex, Object body, HttpHeaders headers,
                                                             HttpStatusCode status, WebRequest request) {
        // Do not return Spring binding errors or upstream exception messages containing submitted data.
        String code = switch (status.value()) {
            case 400 -> "INVALID_REQUEST";
            case 404 -> "NOT_FOUND";
            case 409 -> "CONFLICT";
            case 413 -> "PAYLOAD_TOO_LARGE";
            case 415 -> "UNSUPPORTED_MEDIA_TYPE";
            case 502, 503, 504 -> "DEPENDENCY_UNAVAILABLE";
            default -> "HTTP_" + status.value();
        };
        String message = ex instanceof ResponseStatusException statusException && statusException.getReason() != null
                ? statusException.getReason()
                : switch (status.value()) {
                    case 400 -> "Invalid request";
                    case 404 -> "Resource not found";
                    case 409 -> "Request conflicts with current state";
                    case 413 -> "Payload exceeds allowed size";
                    case 415 -> "Unsupported media type";
                    default -> status.is5xxServerError() ? "Gateway could not complete the request" : "Request rejected";
                };
        return super.handleExceptionInternal(ex, new ApiError(code, message, status.is5xxServerError(),
                false, null), headers, status, request);
    }

    private static ResponseEntity<Object> response(FailureCode code, String detail) {
        return ResponseEntity.status(code.httpStatus()).body(new ApiError(code.name(), code.message(),
                code.retryable(), code.outcomeUnknown(), detail));
    }
}
