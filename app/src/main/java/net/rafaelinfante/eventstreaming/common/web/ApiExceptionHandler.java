package net.rafaelinfante.eventstreaming.common.web;

import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.IllegalOrderTransition;
import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.InvalidCommand;
import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.OrderNotFound;
import net.rafaelinfante.eventstreaming.streams.StreamsNotReadyException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.stream.Collectors;

@RestControllerAdvice
class ApiExceptionHandler {

    @ExceptionHandler(OrderNotFound.class)
    ProblemDetail onNotFound(OrderNotFound ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    }

    @ExceptionHandler(IllegalOrderTransition.class)
    ProblemDetail onIllegalTransition(IllegalOrderTransition ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, ex.getMessage());
    }

    @ExceptionHandler(InvalidCommand.class)
    ProblemDetail onInvalidCommand(InvalidCommand ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_ENTITY, ex.getMessage());
    }

    @ExceptionHandler(StreamsNotReadyException.class)
    ProblemDetail onStreamsNotReady(StreamsNotReadyException ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, ex.getMessage());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    ProblemDetail onValidation(MethodArgumentNotValidException ex) {
        String detail = ex.getBindingResult().getFieldErrors().stream()
                .map(error -> error.getField() + " " + error.getDefaultMessage())
                .collect(Collectors.joining("; "));
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, detail);
    }
}
