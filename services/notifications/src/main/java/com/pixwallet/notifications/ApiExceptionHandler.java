package com.pixwallet.notifications;

import com.pixwallet.notifications.AccountsClient.AccountsUnavailableException;
import java.sql.SQLException;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.ErrorResponse;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/** The web client is thin: every client mistake gets a {code, message} body, and nothing leaks a stack or PII. */
@RestControllerAdvice
class ApiExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<Map<String, String>> unreadable(HttpMessageNotReadableException e) {
        return body(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "Malformed request body");
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    ResponseEntity<Map<String, String>> badParam(MethodArgumentTypeMismatchException e) {
        return body(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "Invalid value for " + e.getName());
    }

    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    ResponseEntity<Map<String, String>> method(HttpRequestMethodNotSupportedException e) {
        return body(HttpStatus.METHOD_NOT_ALLOWED, "METHOD_NOT_ALLOWED", "Method not allowed");
    }

    @ExceptionHandler(HttpMediaTypeNotSupportedException.class)
    ResponseEntity<Map<String, String>> media(HttpMediaTypeNotSupportedException e) {
        return body(HttpStatus.UNSUPPORTED_MEDIA_TYPE, "UNSUPPORTED_MEDIA_TYPE", "Content type not supported");
    }

    @ExceptionHandler(ApiException.class)
    ResponseEntity<Map<String, String>> api(ApiException e) {
        return body(e.status(), e.code(), e.getMessage());
    }

    @ExceptionHandler(AccountsUnavailableException.class)
    ResponseEntity<Map<String, String>> accountsDown(AccountsUnavailableException e) {
        log.warn("Accounts unavailable: {}", e.getMessage());
        return body(HttpStatus.SERVICE_UNAVAILABLE, "ACCOUNTS_UNAVAILABLE", "Accounts service unavailable, retry");
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<Map<String, String>> unexpected(Exception e) {
        if (e instanceof ErrorResponse er) { // Spring's own HTTP errors (404, 406, ...) keep their status
            int status = er.getStatusCode().value();
            log.info("HTTP error status={} type={}", status, e.getClass().getSimpleName());
            String code = status == 404 ? "NOT_FOUND" : status == 406 ? "NOT_ACCEPTABLE"
                    : status < 500 ? "INVALID_REQUEST" : "INTERNAL_ERROR";
            return body(HttpStatus.valueOf(status), code, status < 500 ? "Request not accepted" : "Unexpected error");
        }
        if (e instanceof DataAccessException) {
            // driver messages can embed row values: log class and SQLState only
            Throwable root = NestedExceptionUtils.getMostSpecificCause(e);
            String state = root instanceof SQLException sql ? sql.getSQLState() : null;
            log.error("Unhandled data access error type={} sqlState={}", e.getClass().getSimpleName(), state);
        } else {
            log.error("Unhandled exception", e);
        }
        return body(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", "Unexpected error");
    }

    private static ResponseEntity<Map<String, String>> body(HttpStatus s, String code, String msg) {
        return ResponseEntity.status(s).body(Map.of("code", code, "message", msg));
    }
}
