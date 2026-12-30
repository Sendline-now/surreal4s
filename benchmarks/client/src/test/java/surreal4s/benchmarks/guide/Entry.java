package surreal4s.benchmarks.guide;

import com.surrealdb.RecordId;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record Entry(
    String title,
    int seats,
    long views,
    double ratio,
    boolean open,
    BigDecimal price,
    Instant at,
    Duration length,
    UUID code,
    List<String> tags,
    Rode rode,
    RecordId owner) {}
