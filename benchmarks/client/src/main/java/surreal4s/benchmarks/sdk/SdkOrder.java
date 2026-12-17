package surreal4s.benchmarks.sdk;

import java.util.List;

public record SdkOrder(
    String customer,
    String email,
    String status,
    String currency,
    double total,
    boolean paid,
    int revision,
    String note,
    List<String> tags,
    SdkDelivery delivery,
    List<SdkItem> items) {}
