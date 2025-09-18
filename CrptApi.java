import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class CrptApi {

    private final long windowMillis;
    private final int limit;

    private final Deque<Long> timestamps = new ArrayDeque<>();
    private final ReentrantLock lock = new ReentrantLock(true);
    private final Condition notFull = lock.newCondition();

    private final HttpClient httpClient;
    private final ObjectMapper mapper;
    private final String baseUrl;

    public CrptApi(TimeUnit timeUnit, int requestLimit) {
        this(timeUnit, requestLimit, "https://test.com", HttpClient.newHttpClient(), new ObjectMapper());
    }

    public CrptApi(TimeUnit timeUnit, int requestLimit, String baseUrl, HttpClient httpClient, ObjectMapper mapper) {
        this.windowMillis = timeUnit.toMillis(1);
        this.limit = requestLimit;
        this.baseUrl = baseUrl;
        this.httpClient = httpClient;
        this.mapper = mapper;
    }

    private void acquirePermit() throws InterruptedException {
        lock.lock();
        try {
            while (true) {
                long now = System.currentTimeMillis();
                cleanupOld(now);
                if (timestamps.size() < limit) {
                    timestamps.addLast(now);
                    return;
                }
                long earliest = timestamps.peekFirst();
                long waitUntil = earliest + windowMillis;
                long toWait = waitUntil - now;
                if (toWait <= 0) {
                    continue;
                }
                long nanos = TimeUnit.MILLISECONDS.toNanos(toWait);
                if (nanos > 0) {
                    notFull.awaitNanos(nanos);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private void cleanupOld(long now) {
        while (!timestamps.isEmpty()) {
            long t = timestamps.peekFirst();
            if (t + windowMillis <= now) {
                timestamps.removeFirst();
            } else break;
        }
    }

    private void notifyIfNeeded() {
        lock.lock();
        try {
            notFull.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public HttpResponse<String> createDocument(Object document, String signature) throws IOException, InterruptedException {
        return createDocument(document, signature, "/documents");
    }

    public HttpResponse<String> createDocument(Object document, String signature, String path) throws IOException, InterruptedException {
        acquirePermit();
        try {
            String bodyJson = mapper.writeValueAsString(Map.of("document", document, "signature", signature));

            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + path))
                    .timeout(Duration.ofSeconds(30))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(bodyJson))
                    .build();

            return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        } finally {
            notifyIfNeeded();
        }
    }

    public static class DocumentModel {
        public String id;
        public String productName;
        public int quantity;

        public DocumentModel(String id, String productName, int quantity) {
            this.id = id;
            this.productName = productName;
            this.quantity = quantity;
        }

        public String getId() { return id; }
        public String getProductName() { return productName; }
        public int getQuantity() { return quantity; }
    }
}
