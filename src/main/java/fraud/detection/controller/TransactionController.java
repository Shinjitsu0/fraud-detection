package fraud.detection.controller;

import fraud.detection.model.Transaction;
import fraud.detection.repository.TransactionRepository;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/transactions")
public class TransactionController {

    private final TransactionRepository repository;

    public TransactionController(TransactionRepository repository) {
        this.repository = repository;
    }

    @PostMapping
    public Transaction createTransaction(@RequestBody Transaction transaction) {
        transaction.setStatus(Transaction.Status.NEW);
        // Kafka Streams работает с миллисекундами: без усечения строка в БД
        // оказывается на микросекунды правее границы собственного окна
        transaction.setTimestamp(Instant.now().truncatedTo(ChronoUnit.MILLIS));
        return repository.save(transaction);
    }

    /**
     * Последние операции, сначала новые. Фильтры необязательны.
     *
     * @param status фильтр по статусу: NEW, SUSPICIOUS, CONFIRMED
     * @param userId фильтр по клиенту (параметр запроса user_id)
     * @param limit  сколько вернуть, от 1 до 1000
     */
    @GetMapping
    public List<Transaction> getTransactions(
            @RequestParam(name = "status", required = false) Transaction.Status status,
            @RequestParam(name = "user_id", required = false) Long userId,
            @RequestParam(defaultValue = "50") int limit) {

        if (limit < 1 || limit > 1000) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Параметр limit должен быть в диапазоне от 1 до 1000");
        }

        Pageable page = PageRequest.of(0, limit);

        if (userId != null && status != null) {
            return repository.findByUserIdAndStatusOrderByTimestampDesc(userId, status, page);
        }
        if (userId != null) {
            return repository.findByUserIdOrderByTimestampDesc(userId, page);
        }
        if (status != null) {
            return repository.findByStatusOrderByTimestampDesc(status, page);
        }
        return repository.findAllByOrderByTimestampDesc(page);
    }

    @GetMapping("/{id}")
    public Transaction getTransaction(@PathVariable UUID id) {
        return repository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Транзакция не найдена: " + id));
    }
}
