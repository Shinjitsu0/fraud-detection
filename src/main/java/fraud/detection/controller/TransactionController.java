package fraud.detection.controller;

import fraud.detection.model.Transaction;
import fraud.detection.repository.TransactionRepository;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;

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
        transaction.setTimestamp(Instant.now());
        return repository.save(transaction);
    }
}
