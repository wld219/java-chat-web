import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public final class HistoryStore implements AutoCloseable {
    private final Path root;
    private final Map<Path, BufferedWriter> writers = new ConcurrentHashMap<>();

    public HistoryStore(Path root) throws IOException {
        this.root = root.toAbsolutePath();
        Files.createDirectories(this.root);
    }

    private Path path(String type, String key) {
        String encoded = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(key.getBytes(StandardCharsets.UTF_8));
        return root.resolve(type + "_" + encoded + ".log");
    }

    private String roomKey(String room) { return room.toLowerCase(java.util.Locale.ROOT); }

    private String dmKey(String a, String b) {
        String[] pair = {a.toLowerCase(java.util.Locale.ROOT), b.toLowerCase(java.util.Locale.ROOT)};
        java.util.Arrays.sort(pair);
        return pair[0] + "\u0000" + pair[1];
    }

    public void addRoom(String room, String sender, String text) throws IOException {
        append(path("room", roomKey(room)), sender, text);
    }

    public void addPrivate(String a, String b, String sender, String text) throws IOException {
        append(path("dm", dmKey(a, b)), sender, text);
    }

    private void append(Path file, String sender, String text) throws IOException {
        BufferedWriter w = writers.computeIfAbsent(file, f -> {
            try {
                return Files.newBufferedWriter(f, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        w.write(Protocol.encode(Instant.now().toString(), sender, text));
        w.newLine();
        w.flush();
    }

    public List<String[]> room(String room, int count) throws IOException {
        return tail(path("room", roomKey(room)), count);
    }

    public List<String[]> privateMessages(String a, String b, int count) throws IOException {
        return tail(path("dm", dmKey(a, b)), count);
    }

    private List<String[]> tail(Path file, int count) throws IOException {
        if (!Files.exists(file)) return new ArrayList<>();
        ArrayDeque<String[]> last = new ArrayDeque<>(count);
        try (var reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                try {
                    String[] msg = Protocol.decode(line);
                    if (msg.length != 3) continue;
                    if (last.size() == count) last.removeFirst();
                    last.addLast(msg);
                } catch (IllegalArgumentException ignored) { }
            }
        }
        return new ArrayList<>(last);
    }

    @Override public void close() throws IOException {
        List<IOException> errors = new ArrayList<>();
        for (BufferedWriter w : writers.values()) {
            try { w.close(); } catch (IOException e) { errors.add(e); }
        }
        writers.clear();
        if (!errors.isEmpty()) throw errors.get(0);
    }
}
