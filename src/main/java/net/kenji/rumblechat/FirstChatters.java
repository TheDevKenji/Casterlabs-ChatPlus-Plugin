package net.kenji.rumblechat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import org.jetbrains.annotations.Nullable;

import co.casterlabs.rakurai.json.element.JsonArray;
import co.casterlabs.rakurai.json.element.JsonElement;
import co.casterlabs.rakurai.json.element.JsonObject;
import net.kenji.rumblechat.rumble.Json;

/**
 * Spots first-time chatters on platforms that don't say so themselves.
 *
 * Twitch marks a viewer's first message in a channel (Koi passes it on as the
 * FIRST_TIME_CHATTER attribute). YouTube's live chat API and Rumble's chat feed
 * have nothing like that, so ChatPlus remembers everyone it has seen chat and
 * treats a chatter it has never seen before as a first-timer.
 *
 * The list is saved to first-chatters.json in the plugin's data folder, so it
 * carries over between streams. On the first stream with this on, everyone is
 * new to ChatPlus, so everyone gets flagged once.
 *
 * Keys look like "YOUTUBE:UCabc..." or "RUMBLE:12345".
 */
public final class FirstChatters {
    private static final int MAX_FLAGGED = 1000;
    private static final long SAVE_DELAY_SECONDS = 3;

    private static final ScheduledExecutorService SAVER = Executors.newSingleThreadScheduledExecutor((r) -> {
        Thread t = new Thread(r, "ChatPlus-FirstChatters");
        t.setDaemon(true);
        return t;
    });

    private final File file;
    private final BiConsumer<String, Throwable> log;

    private final Set<String> known = new HashSet<>();
    /** Message IDs flagged as a first message this session, so docks opened later still show them. */
    private final Set<String> flagged = new LinkedHashSet<>();

    private volatile boolean enabled = true;
    private boolean dirty = false;
    private @Nullable ScheduledFuture<?> pendingSave;

    public FirstChatters(File dataDir, BiConsumer<String, Throwable> log) {
        this.file = new File(dataDir, "first-chatters.json");
        this.log = log;
        this.load();
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isEnabled() {
        return this.enabled;
    }

    /**
     * Rumble messages (called by the bridge before the message is sent to Koi).
     *
     * @param live false for chat history replayed on connect: those chatters are
     *             remembered but never flagged.
     * @return true if this message is the chatter's first.
     */
    public synchronized boolean rumble(String userId, String metaId, boolean live) {
        return this.track("RUMBLE:" + userId, metaId, !live);
    }

    /**
     * Asked by the dock for messages from platforms with no first-time flag of their own.
     *
     * @param historical messages replayed when the dock opens. They can still show as
     *                   first-timers if they were flagged earlier this session, but a
     *                   chatter seen for the first time in a replay is only remembered.
     */
    public synchronized boolean check(String key, @Nullable String metaId, boolean historical) {
        if (metaId != null && this.flagged.contains(metaId)) return true;
        // Rumble chatters (sender IDs "rumble-...") are tracked by the bridge, which sees
        // them first. The dock only asks about them to find out what was flagged.
        if (key == null || key.contains(":rumble-")) return false;
        return this.track(key, metaId, historical);
    }

    private boolean track(String key, @Nullable String metaId, boolean historical) {
        if (metaId != null && this.flagged.contains(metaId)) return true;
        if (!this.enabled || key == null || key.isEmpty()) return false;

        if (!this.known.add(key)) return false;
        this.markDirty();
        if (historical || metaId == null) return false;

        this.flagged.add(metaId);
        if (this.flagged.size() > MAX_FLAGGED) {
            Iterator<String> it = this.flagged.iterator();
            it.next();
            it.remove();
        }
        return true;
    }

    /** Forgets everyone (the next message from each chatter counts as their first again). */
    public synchronized void forgetAll() {
        this.known.clear();
        this.markDirty();
    }

    public synchronized int knownCount() {
        return this.known.size();
    }

    /* ---------------- */
    /* Saving           */
    /* ---------------- */

    private void markDirty() {
        this.dirty = true;
        if (this.pendingSave == null || this.pendingSave.isDone()) {
            this.pendingSave = SAVER.schedule(this::save, SAVE_DELAY_SECONDS, TimeUnit.SECONDS);
        }
    }

    /** Writes the list now if anything changed (also called when the plugin closes). */
    public void save() {
        List<String> snapshot;
        synchronized (this) {
            if (!this.dirty) return;
            this.dirty = false;
            snapshot = new ArrayList<>(this.known);
        }
        try {
            Collections.sort(snapshot);
            Map<String, Object> o = JsonOut.obj();
            o.put("version", 1);
            o.put("known", snapshot);

            File dir = this.file.getParentFile();
            if (dir != null) dir.mkdirs();
            File tmp = new File(this.file.getPath() + ".tmp");
            Files.write(tmp.toPath(), JsonOut.write(o).getBytes(StandardCharsets.UTF_8));
            Files.move(tmp.toPath(), this.file.toPath(), StandardCopyOption.REPLACE_EXISTING);
        } catch (Throwable t) {
            this.log.accept("Couldn't save first-chatters.json: " + t, null);
            synchronized (this) {
                this.dirty = true;
            }
        }
    }

    private void load() {
        if (!this.file.isFile()) return;
        try {
            JsonObject o = Json.parseObject(new String(Files.readAllBytes(this.file.toPath()), StandardCharsets.UTF_8));
            JsonArray arr = Json.arr(o, "known");
            if (arr == null) return;
            for (JsonElement e : arr) {
                String k = Json.elemStr(e);
                if (k != null) this.known.add(k);
            }
            this.log.accept("First-time chatters: remembering " + this.known.size() + " chatters.", null);
        } catch (Throwable t) {
            this.log.accept("Couldn't read first-chatters.json (starting fresh): " + t, null);
        }
    }
}
