package bzn.wallet.pg;

import bzn.core.id.Uuid7;
import bzn.wallet.api.AccountIds;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.TimeUnit;

/** Dùng nội bộ sau khi xác minh nghiệp vụ. Chỉ COMPLETED xác nhận bên nhận đã có tiền. */
public final class WalletTransfers {
    public enum Stage { REQUESTED, IN_TRANSIT, COMPLETED, REJECTED }
    public record Order(UUID id, long from, long to, int currency, long amount) {
        public Order {
            if (id == null || !Uuid7.isV7(id) || from <= 0 || to <= 0 || from == to || amount <= 0
                    || (currency != 1 && currency != 2)) throw new IllegalArgumentException("Lệnh chuyển không hợp lệ");
        }
    }

    public static final int RECOVERY_WORKERS = 3;
    private static final int RECOVERY_LIMIT = 64;
    private static final int PER_PARTITION = 16;
    private static final System.Logger LOG = System.getLogger(WalletTransfers.class.getName());
    private final PgWalletService wallet;

    public WalletTransfers(PgWalletService wallet) {
        this.wallet = Objects.requireNonNull(wallet);
    }

    /** Ghi bền ý định trước khi cho phép trừ tiền. Mã dùng lại phải khớp toàn bộ nội dung. */
    public Stage submit(Order order) throws SQLException {
        int part = AccountIds.partition(order.from());
        UUID source = AccountIds.player(order.from(), order.currency());
        UUID destination = AccountIds.player(order.to(), order.currency());
        try (var c = wallet.dataSource().getConnection()) {
            c.setAutoCommit(false);
            fence(c, part);
            if (order.id().compareTo(wallet.oldestOnline()) < 0) throw new IllegalArgumentException("Mã đã hết hạn");
            try (var save = c.prepareStatement("""
                    INSERT INTO wallet_transfer(request_id,source_id,destination_id,source_part,destination_part,currency,amount)
                    SELECT ?,a.account_id,b.account_id,a.partition_id,b.partition_id,a.currency,?
                    FROM account a JOIN account b ON a.currency=b.currency
                    WHERE a.account_id=? AND b.account_id=? AND a.kind=1 AND b.kind=1
                      AND a.partition_id=? AND b.partition_id=? AND a.currency=?
                    ON CONFLICT(request_id) DO NOTHING
                    """)) {
                save.setObject(1, order.id());
                save.setLong(2, order.amount());
                save.setObject(3, source);
                save.setObject(4, destination);
                save.setInt(5, part);
                save.setInt(6, AccountIds.partition(order.to()));
                save.setInt(7, order.currency());
                save.executeUpdate();
            }
            Stage result;
            try (var load = c.prepareStatement("""
                    SELECT stage FROM wallet_transfer WHERE request_id=? AND source_id=? AND destination_id=?
                        AND amount=? AND currency=?
                    """)) {
                load.setObject(1, order.id());
                load.setObject(2, source);
                load.setObject(3, destination);
                load.setLong(4, order.amount());
                load.setInt(5, order.currency());
                try (var r = load.executeQuery()) {
                    if (!r.next()) throw new IllegalArgumentException("Thiếu tài khoản hoặc mã chuyển khác nội dung");
                    result = Stage.valueOf(r.getString(1));
                }
            }
            c.commit();
            return result;
        }
    }

    long fence(Connection c, int part) throws SQLException {
        long epoch = wallet.epoch(part);
        if (wallet.running() && epoch > 0) {
            try (var lock = c.prepareStatement("SELECT h.owner_epoch FROM " + wallet.ownershipRows()
                    + " WHERE h.partition_id=? AND h.owner_node=? FOR SHARE OF h")) {
                lock.setInt(1, part);
                lock.setString(2, wallet.config().node());
                try (var r = lock.executeQuery()) {
                    if (r.next() && r.getLong(1) == epoch) return epoch;
                }
            }
        }
        throw new SQLTransientException("Cần chuyển lệnh tới chủ phân vùng " + part);
    }

    /** Thực hiện tối đa một chặng. Nếu mất phản hồi, tiếp tục theo cùng mã từ trạng thái đã ghi. */
    public Stage advance(UUID id) throws SQLException {
        return advance(id, null);
    }

    private Stage advance(UUID id, Integer expectedPart) throws SQLException {
        try (var c = wallet.dataSource().getConnection()) {
            c.setAutoCommit(false);
            try (var bounds = c.createStatement()) {
                bounds.execute("SET LOCAL lock_timeout='2s'");
            }
            Stage stage;
            Integer part;
            try (var load = c.prepareStatement("SELECT stage,next_part FROM wallet_transfer WHERE request_id=? FOR UPDATE")) {
                load.setObject(1, id);
                try (var r = load.executeQuery()) {
                    if (!r.next()) throw new IllegalArgumentException("Chưa tiếp nhận lệnh chuyển");
                    stage = Stage.valueOf(r.getString(1));
                    part = r.getObject(2, Integer.class);
                }
            }
            // Có thể lệnh đã đổi chặng sau lúc quét. Để đúng phân vùng nhận chặng sau.
            if (part != null && (expectedPart == null || expectedPart.equals(part))) {
                long epoch = fence(c, part);
                try (var update = c.prepareStatement("SELECT bzn_wallet_transfer_step(?,?,?,?)")) {
                    update.setObject(1, id);
                    update.setInt(2, part);
                    update.setString(3, wallet.config().node());
                    update.setLong(4, epoch);
                    try (var r = update.executeQuery()) {
                        r.next();
                        stage = Stage.valueOf(r.getString(1));
                    }
                }
            }
            c.commit();
            return stage;
        }
    }

    /** Chuyển một phê duyệt thành lệnh có chủ và mã cố định. Không tự sửa số dư. */
    boolean queueApproved() throws SQLException {
        int[] parts = wallet.ownedPartitions();
        if (parts.length == 0) return false;
        try (var c = wallet.dataSource().getConnection()) {
            c.setAutoCommit(false);
            try (var bounds = c.createStatement()) {
                bounds.execute("SET LOCAL lock_timeout='2s'");
            }
            UUID id;
            int part;
            // Lọc trước LIMIT để một hồ sơ cần đối soát không chặn các yêu cầu hợp lệ phía sau.
            try (var q = c.prepareStatement("""
                    SELECT r.review_id,t.destination_part FROM wallet_review r JOIN wallet_transfer t
                      ON t.request_id=r.original
                    WHERE r.refund_id IS NOT NULL AND r.queued_at IS NULL AND t.destination_part=ANY(?)
                      AND r.decision='APPROVE' AND r.maker<>r.reviewer AND t.stage='COMPLETED'
                      AND r.amount=t.amount AND r.currency=t.currency
                      AND uuid_extract_version(r.refund_id)=7 AND r.refund_id>=bzn_wallet_oldest_online()
                      AND NOT EXISTS (SELECT FROM wallet_transfer existing WHERE existing.request_id=r.refund_id)
                    ORDER BY r.review_id LIMIT 1 FOR UPDATE OF r SKIP LOCKED
                    """)) {
                q.setArray(1, c.createArrayOf("int4", PgWalletService.box(parts)));
                try (var row = q.executeQuery()) {
                    if (!row.next()) {
                        c.rollback();
                        return false;
                    }
                    id = row.getObject(1, UUID.class);
                    part = row.getInt(2);
                }
            }
            fence(c, part);
            try (var insert = c.prepareStatement("""
                    INSERT INTO wallet_transfer(request_id,source_id,destination_id,source_part,destination_part,currency,amount)
                    SELECT r.refund_id,t.destination_id,t.source_id,t.destination_part,t.source_part,t.currency,t.amount
                    FROM wallet_review r JOIN wallet_transfer t ON t.request_id=r.original
                    WHERE r.review_id=? AND t.destination_part=? AND r.amount=t.amount AND r.currency=t.currency
                      AND r.decision='APPROVE' AND r.maker<>r.reviewer AND t.stage='COMPLETED'
                      AND r.refund_id>=bzn_wallet_oldest_online()
                    """); var finish = c.prepareStatement("UPDATE wallet_review SET queued_at=clock_timestamp() WHERE review_id=?")) {
                insert.setObject(1, id);
                insert.setInt(2, part);
                if (insert.executeUpdate()!=1) throw new SQLException("Yêu cầu hoàn chưa đủ điều kiện");
                finish.setObject(1, id);
                finish.executeUpdate();
            }
            c.commit();
            return true;
        }
    }

    private record Pending(UUID id, int part) {}

    private List<Pending> pending(UUID after, Set<Integer> busy, int limit) throws SQLException {
        int[] parts = Arrays.stream(wallet.ownedPartitions()).filter(part -> !busy.contains(part)).toArray();
        if (parts.length == 0) return List.of();
        try (var c = wallet.dataSource().getConnection();
             var load = c.prepareStatement("""
                     SELECT request_id,next_part FROM wallet_transfer WHERE next_part = ANY(?) AND request_id>?
                     ORDER BY request_id LIMIT ?
                     """)) {
            var ids = new ArrayList<Pending>();
            load.setArray(1, c.createArrayOf("int4", PgWalletService.box(parts)));
            load.setObject(2, after);
            load.setInt(3, limit);
            try (var rs = load.executeQuery()) {
                while (rs.next()) ids.add(new Pending(rs.getObject(1, UUID.class), rs.getInt(2)));
            }
            return ids;
        }
    }

    public AutoCloseable startRecovery() {
        var recovery = new Recovery();
        recovery.timer.scheduleWithFixedDelay(recovery::scan, 0, 200, TimeUnit.MILLISECONDS);
        recovery.timer.scheduleWithFixedDelay(recovery::refund, 0, 1, TimeUnit.SECONDS);
        return recovery;
    }

    /** Mỗi phân vùng có tối đa một nhóm. Giới hạn bao gồm cả lệnh đang chạy và đang đợi. */
    private final class Recovery implements AutoCloseable {
        private static final UUID FIRST = new UUID(0, 0);
        private final Set<Integer> busy = ConcurrentHashMap.newKeySet();
        private final AtomicInteger slots = new AtomicInteger(RECOVERY_LIMIT);
        private final ScheduledExecutorService timer = Executors.newScheduledThreadPool(2,
                Thread.ofPlatform().daemon().name("wallet-transfer-scan-", 0).factory());
        private final ExecutorService workers = Executors.newFixedThreadPool(RECOVERY_WORKERS,
                Thread.ofVirtual().name("wallet-transfer-", 0).factory());
        private UUID cursor = FIRST;

        private void scan() {
            int limit = slots.get();
            if (!wallet.running() || limit == 0) return;
            try {
                var batch = pending(cursor, busy, limit);
                // Một phân vùng đang chờ không thể chiếm hết chỗ. Tiếp tục từ mã đã nhận cuối cùng.
                var groups = new LinkedHashMap<Integer, List<UUID>>();
                int taken = 0;
                for (Pending item : batch) {
                    var ids = groups.computeIfAbsent(item.part(), ignored -> new ArrayList<>());
                    if (ids.size() == PER_PARTITION) break;
                    ids.add(item.id());
                    cursor = item.id();
                    taken++;
                }
                if (taken == batch.size() && taken < limit) cursor = FIRST;
                for (var group : groups.entrySet()) {
                    int part = group.getKey();
                    var ids = group.getValue();
                    if (!busy.add(part)) continue;
                    // Chỉ lịch quét này lấy chỗ. Các luồng xử lý chỉ trả chỗ.
                    slots.addAndGet(-ids.size());
                    try {
                        workers.execute(() -> recover(part, ids));
                    } catch (RuntimeException failure) {
                        busy.remove(part);
                        slots.addAndGet(ids.size());
                        throw failure;
                    }
                }
            } catch (SQLException | RuntimeException failure) {
                if (!timer.isShutdown()) LOG.log(System.Logger.Level.WARNING, "Không quét được chuyển khoản", failure);
            }
        }

        private void recover(int part, List<UUID> ids) {
            try {
                for (UUID id : ids) {
                    if (workers.isShutdown() || !wallet.running()) break;
                    try {
                        advance(id, part);
                    } catch (SQLTransientException moved) {
                        // Chủ hiện tại tiếp tục bằng cùng mã.
                    } catch (SQLException | RuntimeException failure) {
                        if (!workers.isShutdown()) LOG.log(System.Logger.Level.WARNING, "Lỗi chặng chuyển " + id, failure);
                    }
                }
            } finally {
                busy.remove(part);
                slots.addAndGet(ids.size());
            }
        }

        private void refund() {
            if (!wallet.running()) return;
            try {
                queueApproved();
            } catch (SQLException | RuntimeException failure) {
                if (!timer.isShutdown()) LOG.log(System.Logger.Level.WARNING, "Chưa xếp được lệnh hoàn", failure);
            }
        }

        @Override
        public void close() {
            timer.shutdownNow();
            workers.shutdownNow();
            try {
                if (!timer.awaitTermination(3, TimeUnit.SECONDS) || !workers.awaitTermination(3, TimeUnit.SECONDS)) {
                    LOG.log(System.Logger.Level.WARNING, "Còn chặng chuyển khi dừng");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
