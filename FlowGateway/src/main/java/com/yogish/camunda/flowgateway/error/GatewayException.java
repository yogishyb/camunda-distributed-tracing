package com.yogish.camunda.flowgateway.error;

import io.camunda.client.api.command.ClientHttpException;
import io.camunda.client.api.command.ClientStatusException;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.net.http.HttpTimeoutException;
import java.util.concurrent.TimeoutException;

/** Safe exception projection: never include upstream response bodies, raw payloads or credentials. */
public final class GatewayException extends RuntimeException {
    private final FailureCode code;
    private final String detail;

    public GatewayException(FailureCode code) {
        this(code, null);
    }

    private GatewayException(FailureCode code, String detail) {
        super(code.message());
        this.code = code;
        this.detail = detail;
    }

    public FailureCode code() { return code; }
    public String detail() { return detail; }

    public static GatewayException camunda(RuntimeException failure) {
        if (failure instanceof GatewayException gateway) return gateway;
        Throwable cause = failure;
        for (int depth = 0; cause != null && depth < 20; depth++, cause = cause.getCause()) {
            if (cause instanceof ClientHttpException http) {
                int status = http.code();
                FailureCode code = status == 408 || status == 504 ? FailureCode.CAMUNDA_TIMEOUT
                        : status == 429 || status >= 500 ? FailureCode.CAMUNDA_UNAVAILABLE
                        : status == 409 ? FailureCode.CAMUNDA_OUTCOME_UNKNOWN
                        : status >= 400 ? FailureCode.CAMUNDA_REJECTED : FailureCode.CAMUNDA_OUTCOME_UNKNOWN;
                return new GatewayException(code, "HTTP " + status);
            }
            if (cause instanceof ClientStatusException grpc) return grpc(grpc.getStatusCode());
            if (cause instanceof StatusRuntimeException grpc) return grpc(grpc.getStatus().getCode());
            if (cause instanceof StatusException grpc) return grpc(grpc.getStatus().getCode());
            if (cause instanceof TimeoutException || cause instanceof SocketTimeoutException || cause instanceof HttpTimeoutException)
                return new GatewayException(FailureCode.CAMUNDA_TIMEOUT, cause.getClass().getSimpleName());
            if (cause instanceof ConnectException || cause instanceof NoRouteToHostException || cause instanceof UnknownHostException)
                return new GatewayException(FailureCode.CAMUNDA_UNAVAILABLE, cause.getClass().getSimpleName());
        }
        return new GatewayException(FailureCode.CAMUNDA_OUTCOME_UNKNOWN, failure.getClass().getSimpleName());
    }

    private static GatewayException grpc(Status.Code status) {
        FailureCode code = switch (status) {
            case UNAVAILABLE, RESOURCE_EXHAUSTED -> FailureCode.CAMUNDA_UNAVAILABLE;
            case DEADLINE_EXCEEDED -> FailureCode.CAMUNDA_TIMEOUT;
            case INVALID_ARGUMENT, NOT_FOUND, FAILED_PRECONDITION, PERMISSION_DENIED, UNAUTHENTICATED,
                 UNIMPLEMENTED, OUT_OF_RANGE -> FailureCode.CAMUNDA_REJECTED;
            default -> FailureCode.CAMUNDA_OUTCOME_UNKNOWN;
        };
        return new GatewayException(code, "gRPC " + status.name());
    }
}
