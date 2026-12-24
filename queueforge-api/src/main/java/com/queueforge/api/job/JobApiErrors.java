package com.queueforge.api.job;

import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice(assignableTypes = JobController.class)
class JobApiErrors {
    @ExceptionHandler(JobService.InvalidKeyException.class)
    ProblemDetail invalidKey() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST,
                "Supply one Idempotency-Key with 1 to 128 visible ASCII characters excluding commas.");
    }

    @ExceptionHandler(JobService.IdempotencyConflictException.class)
    ProblemDetail keyConflict() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT,
                "The idempotency key is already associated with a different request.");
    }

    @ExceptionHandler(JobService.RetryConflictException.class)
    ProblemDetail invalidRetry() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "Only FAILED jobs can be retried.");
    }

    @ExceptionHandler(JobService.DemoDisabledException.class)
    ProblemDetail disabledDemo() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Demo failures are disabled.");
    }

    @ExceptionHandler(JobNotFoundException.class)
    ProblemDetail notFound() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, "Job not found.");
    }

    @ExceptionHandler({MethodArgumentTypeMismatchException.class, HandlerMethodValidationException.class})
    ProblemDetail invalidParameters() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Invalid job ID or query parameter.");
    }

    @ExceptionHandler({MethodArgumentNotValidException.class, HttpMessageNotReadableException.class})
    ProblemDetail invalidBody() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST,
                "Expected TEXT_STATS with text (1–65536 UTF-8 bytes), DEMO_DELAY with seconds (0–10), "
                        + "CSV_SUMMARY with csv (up to 256 KiB UTF-8) and a numeric column name, "
                        + "or, in dev/test, DEMO_FAIL with failures (1–10) or permanent=true. "
                        + "maxAttempts must be an integer from 1 to 10.");
    }

    @ExceptionHandler({DataAccessException.class, TransactionException.class})
    ProblemDetail storageError() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, "Job storage operation failed.");
    }
}
