import java.io.*;
import java.net.*;
import java.util.concurrent.atomic.AtomicBoolean;

public final class Session implements AutoCloseable {
    public final String name;
    public final Socket socket;
    public final PrintWriter out;
    public volatile String room = "lobby";
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public Session(String name, Socket socket, PrintWriter out) {
        this.name = name;
        this.socket = socket;
        this.out = out;
    }

    public synchronized boolean send(String... fields) {
        if (closed.get() || socket.isClosed()) return false;
        out.println(Protocol.encode(fields));
        return !out.checkError();
    }

    @Override public void close() {
        if (!closed.compareAndSet(false, true)) return;
        try { socket.close(); } catch (IOException ignored) { }
        try { out.close(); } catch (Exception ignored) { }
    }
}
