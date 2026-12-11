package com.example.ftp.api.web;

import com.example.ftp.api.transaction.Exceptions.ConflictException;
import com.example.ftp.api.transaction.Exceptions.TransactionNotFoundException;
import com.example.ftp.api.transaction.Exceptions.UnprocessableTransactionException;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * Turns every error into an RFC 9457 "problem detail" JSON body
 * ({@code type, title, status, detail, instance}), so clients get one consistent error shape.
 * Validation errors add an {@code errors} array with one entry per invalid field.
 */
@RestControllerAdvice
public class ApiExceptionHandler extends ResponseEntityExceptionHandler {

    private final RequestMetrics metrics;

    public ApiExceptionHandler(RequestMetrics metrics) {
        this.metrics = metrics;
    }

    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex,
            HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST,
                "Request validation failed");
        problem.setTitle("Invalid request");
        metrics.record(RequestMetrics.Outcome.INVALID);
        List<Map<String, String>> errors = ex.getBindingResult().getFieldErrors().stream()
                .map(fe -> Map.of("field", fe.getField(),
                        "message", String.valueOf(fe.getDefaultMessage())))
                .toList();
        problem.setProperty("errors", errors);
        return ResponseEntity.badRequest().body(problem);
    }

    @Override
    protected ResponseEntity<Object> handleHttpMessageNotReadable(HttpMessageNotReadableException ex,
            HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        // Malformed JSON, wrong types, unknown enum values, bad timestamps, unknown fields.
        // Internal parser messages are not echoed back to the client.
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST,
                "Malformed request body: check JSON syntax, field types, enum values (type: DEBIT|CREDIT), "
                        + "ISO-8601 timestamps, and that no unknown fields are present");
        problem.setTitle("Malformed request");
        metrics.record(RequestMetrics.Outcome.MALFORMED);
        return ResponseEntity.badRequest().body(problem);
    }

    @ExceptionHandler(ConflictException.class)
    ProblemDetail conflict(ConflictException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, ex.getMessage());
        problem.setTitle("Conflict");
        metrics.record(RequestMetrics.Outcome.CONFLICT);
        return problem;
    }

    @ExceptionHandler(UnprocessableTransactionException.class)
    ProblemDetail unprocessable(UnprocessableTransactionException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_CONTENT, ex.getMessage());
        problem.setTitle("Unprocessable transaction");
        metrics.record(RequestMetrics.Outcome.UNPROCESSABLE);
        return problem;
    }

    @ExceptionHandler(TransactionNotFoundException.class)
    ProblemDetail notFound(TransactionNotFoundException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
        problem.setTitle("Not found");
        return problem;
    }
}
