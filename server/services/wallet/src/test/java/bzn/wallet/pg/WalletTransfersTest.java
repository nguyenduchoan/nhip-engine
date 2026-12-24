package bzn.wallet.pg;

import static bzn.wallet.pg.WalletTransfers.Stage.COMPLETED;
import static bzn.wallet.pg.WalletTransfers.Stage.IN_TRANSIT;
import static bzn.wallet.pg.WalletTransfers.Stage.REJECTED;
import static bzn.wallet.pg.WalletTransfers.Stage.REQUESTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import bzn.core.id.Uuid7Generator;
import bzn.core.time.Clock;
import bzn.testkit.containers.BznContainers;
import bzn.wallet.api.AccountIds;
import bzn.wallet.api.WalletRequest;
import bzn.wallet.api.WalletStatus;
import bzn.wallet.pg.WalletTransfers.Order;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.postgresql.PostgreSQLContainer;

class WalletTransfersTest {
    private static final PostgreSQLContainer PG = BznContainers.postgres();
    private static final Uuid7Generator IDS = Uuid7Generator.system();
    private static WalletDb db;

    @BeforeAll
    static void init() throws SQLException {
        PG.start();
        db = new WalletDb(PG).migrate();
        db.openPlayers(10, 18, 1, 100);
        db.openPlayers(10, 18, 2, 50);
    }

    @AfterAll
    static void end() {
        PG.stop();
    }

    private static PgWalletService owner(String node, int... parts) throws SQLException {
        return new PgWalletService(db.ds, PgWalletService.Config.defaults(node).withLanes(1)
                .withPartitions(parts).withTiming(0, 0, 0), Clock.system(), null).start();
    }

    private static void audit() throws SQLException {
        assertThat(db.violations()).isEmpty();
        assertThat(db.count("SELECT count(*) FROM wallet_transfer_audit WHERE clearing<>in_transit")).isZero();
    }

    @Test
    @SuppressWarnings("try")
    void sixtyFourLockedDebitsLeaveRecoveryCapacityForAnUnrelatedPartition() throws Exception {
        db.openPlayers(40, 43, 1, 100);
        db.exec("""
                INSERT INTO wallet_transfer(request_id,source_id,destination_id,source_part,destination_part,currency,amount)
                SELECT uuidv7(),bzn_wallet_account_id(1,40,1),bzn_wallet_account_id(1,41,1),40,41,1,1
                  FROM generate_series(1,64)
                """);
        try (var node = owner("backlog",40,41,42,43); var lock = db.connect(); var sql = lock.createStatement()) {
            lock.setAutoCommit(false);
            sql.execute("SELECT 1 FROM account WHERE account_id=bzn_wallet_account_id(1,40,1) FOR UPDATE");
            var transfers = new WalletTransfers(node);
            var independent = new Order(IDS.next(),42,43,1,5);
            assertThat(transfers.submit(independent)).isEqualTo(REQUESTED);
            try (var recovery = transfers.startRecovery()) {
                long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (db.count("SELECT count(*) FROM wallet_transfer WHERE source_part=42 AND stage='COMPLETED'") == 0
                        && System.nanoTime() < end) Thread.sleep(30);
                assertThat(db.balance(43, 1)).containsExactly(105,0);
                assertThat(db.count("SELECT count(*) FROM wallet_transfer WHERE source_part=40 AND stage='REQUESTED'"))
                        .isEqualTo(64);
                try (var blocked = sql.executeQuery("""
                        SELECT count(*) FROM pg_stat_activity WHERE pg_backend_pid()=ANY(pg_blocking_pids(pid))
                        """)) {
                    assertThat(blocked.next()).isTrue();
                    assertThat(blocked.getInt(1)).isOne();
                }
                lock.rollback();
                end = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
                while (db.count("SELECT count(*) FROM wallet_transfer WHERE source_part=40 AND stage='COMPLETED'") != 64
                        && System.nanoTime() < end) Thread.sleep(50);
                assertThat(db.balance(40, 1)).containsExactly(36,0);
                assertThat(db.balance(41, 1)).containsExactly(164,0);
                assertThat(db.balance(42, 1)).containsExactly(95,0);
                audit();
            }
        }
    }

    @Test
    void reversalUsesDifferentApproverLimitsStableIdsAndLedgerScope() throws Exception {
        db.exec("""
                CREATE ROLE review_writer;
                CREATE ROLE review_checker;
                GRANT EXECUTE ON FUNCTION bzn_request_reversal(uuid,uuid,text) TO review_writer;
                GRANT EXECUTE ON FUNCTION bzn_decide_reversal(uuid,text,text) TO review_writer,review_checker;
                INSERT INTO wallet_review_limit VALUES(1,50,50);
                """);
        var original = new Order(IDS.next(), 17, 18, 1, 30);
        var other = new Order(IDS.next(), 17, 18, 1, 30);
        try (var node = owner("correction",17,18); var c = db.ds.getConnection(); var sql = c.createStatement()) {
            var service = new WalletTransfers(node);
            for (var transfer : java.util.List.of(original, other)) {
                service.submit(transfer);
                assertThat(service.advance(transfer.id())).isEqualTo(IN_TRANSIT);
                assertThat(service.advance(transfer.id())).isEqualTo(COMPLETED);
            }
            assertThat(node.history(17,1,null,original.id()).get()).extracting(bzn.wallet.api.WalletService.Entry::amount)
                    .containsExactly(-30L);
            assertThat(node.history(18,1,null,original.id()).get()).extracting(bzn.wallet.api.WalletService.Entry::amount)
                    .containsExactly(30L);
            assertThat(node.history(15,1,null,original.id()).get()).isEmpty();
            var review = IDS.next();
            var second = IDS.next();
            String make = "SELECT bzn_request_reversal('" + review + "','" + original.id() + "','Hoàn nhầm')";
            String approve = "SELECT bzn_decide_reversal('" + review + "','APPROVE','Đã kiểm')";
            sql.execute("SET SESSION AUTHORIZATION review_writer");
            sql.execute(make);
            sql.execute(make);
            sql.execute("SELECT bzn_request_reversal('" + second + "','" + other.id() + "','Đối soát')");
            assertThatThrownBy(() -> sql.execute(approve)).isInstanceOf(SQLException.class);
            assertThat(service.queueApproved()).isFalse();
            sql.execute("RESET SESSION AUTHORIZATION");
            sql.execute("SET SESSION AUTHORIZATION review_checker");
            assertThatThrownBy(() -> sql.execute(make)).isInstanceOf(SQLException.class);
            java.util.UUID refund;
            try (var r = sql.executeQuery(approve)) {
                assertThat(r.next()).isTrue();
                refund = r.getObject(1, java.util.UUID.class);
            }
            try (var r = sql.executeQuery(approve)) {
                assertThat(r.next()).isTrue();
                assertThat(r.getObject(1, java.util.UUID.class)).isEqualTo(refund);
            }
            assertThatThrownBy(() -> sql.execute("SELECT bzn_decide_reversal('" + second + "','APPROVE','Vượt hạn mức')"))
                    .isInstanceOf(SQLException.class);
            sql.execute("SELECT bzn_decide_reversal('" + second + "','DECLINE','Vượt hạn mức')");
            assertThat(db.balance(17,1)).containsExactly(40,0);
            assertThat(service.queueApproved()).isTrue();
            assertThat(service.queueApproved()).isFalse();
            assertThat(service.advance(refund)).isEqualTo(IN_TRANSIT);
            audit();
            assertThat(service.advance(refund)).isEqualTo(COMPLETED);
            assertThat(service.advance(refund)).isEqualTo(COMPLETED);
            assertThat(db.balance(17,1)).containsExactly(70,0);
            assertThat(db.balance(18,1)).containsExactly(130,0);
            audit();
        }
    }

    @Test
    void ineligibleRefundsDoNotBlockLaterApprovedRefund() throws Exception {
        db.openPlayers(50, 51, 1, 100);
        var expired = new Order(IDS.next(), 50, 51, 1, 1);
        var duplicate = new Order(IDS.next(), 50, 51, 1, 1);
        var mismatch = new Order(IDS.next(), 50, 51, 1, 1);
        var valid = new Order(IDS.next(), 50, 51, 1, 1);
        try (var node = owner("refund-queue", 50, 51); var c = db.ds.getConnection()) {
            var service = new WalletTransfers(node);
            for (var order : List.of(expired, duplicate, mismatch, valid)) {
                service.submit(order);
                service.advance(order.id());
                assertThat(service.advance(order.id())).isEqualTo(COMPLETED);
            }
            record Review(Order original, UUID refund, long amount) {}
            var oldRefund = UUID.fromString("00000000-0000-7000-8000-000000000000");
            var newRefund = IDS.next();
            try (var insert = c.prepareStatement("""
                    INSERT INTO wallet_review(review_id,original,currency,amount,maker,reason,reviewer,decision,note,refund_id)
                    VALUES(?,?,1,?,'maker','reason','reviewer','APPROVE','note',?)
                    """)) {
                for (var row : List.of(new Review(expired, oldRefund, 1), new Review(duplicate, duplicate.id(), 1),
                        new Review(mismatch, IDS.next(), 2), new Review(valid, newRefund, 1))) {
                    insert.setObject(1, IDS.next());
                    insert.setObject(2, row.original().id());
                    insert.setLong(3, row.amount());
                    insert.setObject(4, row.refund());
                    insert.executeUpdate();
                }
            }
            assertThat(service.queueApproved()).isTrue();
            assertThat(service.queueApproved()).isFalse();
            assertThat(db.count("SELECT count(*) FROM wallet_review r JOIN wallet_transfer t ON t.request_id=r.original"
                    + " WHERE t.destination_part=51 AND r.queued_at IS NULL")).isEqualTo(3);
            assertThat(service.advance(newRefund)).isEqualTo(IN_TRANSIT);
            assertThat(service.advance(newRefund)).isEqualTo(COMPLETED);
            assertThat(db.balance(50, 1)).containsExactly(97, 0);
            assertThat(db.balance(51, 1)).containsExactly(103, 0);
            audit();
        }
    }

    @Test
    void persistBeforeWriteFenceOldOwnersAndReplayAfterDestinationCommit() throws Exception {
        Order order = new Order(IDS.next(), 10, 11, 1, 80);
        try (var a = owner("a",10); var b = owner("b",11)) {
            var oldSource = new WalletTransfers(a);
            var oldDestination = new WalletTransfers(b);
            assertThat(oldSource.submit(order)).isEqualTo(REQUESTED);
            assertThat(oldSource.submit(order)).isEqualTo(REQUESTED);
            assertThatThrownBy(() -> oldDestination.submit(order)).isInstanceOf(SQLTransientException.class);
            assertThatThrownBy(() -> oldSource.submit(new Order(order.id(), 10, 11, 1, 81)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> oldSource.submit(new Order(order.id(), 10, 12, 1, 80)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> oldSource.submit(new Order(IDS.next(), 10, 999, 1, 40)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(db.balance(10, 1)).containsExactly(100, 0);
            try (var newA = owner("new-a",10)) {
                var source = new WalletTransfers(newA);
                assertThatThrownBy(() -> oldSource.advance(order.id())).isInstanceOf(SQLTransientException.class);
                assertThat(source.advance(order.id())).isEqualTo(IN_TRANSIT);
                assertThat(source.submit(order)).isEqualTo(IN_TRANSIT);
                assertThatThrownBy(() -> source.advance(order.id())).isInstanceOf(SQLTransientException.class);
                assertThat(db.balance(10, 1)).containsExactly(20, 0);
                assertThat(db.balance(11, 1)).containsExactly(100, 0);
                var attempt = new WalletRequest.Credit(IDS.next(), 11, 1, AccountIds.of(AccountIds.CLEARING, 1024, 1), 80);
                assertThat(b.submit(attempt).get(3, TimeUnit.SECONDS).status()).isEqualTo(WalletStatus.INVALID);
                db.exec("SELECT * FROM bzn_wallet_apply(bzn_wallet_account_id(7,1024,1))");
                assertThat(db.count("SELECT clearing FROM wallet_transfer_audit WHERE currency=1")).isEqualTo(80);
                audit();
                try (var newB = owner("new-b",11)) {
                    assertThatThrownBy(() -> oldDestination.advance(order.id())).isInstanceOf(SQLTransientException.class);
                    var target = new WalletTransfers(newB);
                    try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                        var one = pool.submit(() -> target.advance(order.id()));
                        var two = pool.submit(() -> target.advance(order.id()));
                        assertThat(one.get()).isEqualTo(COMPLETED);
                        assertThat(two.get()).isEqualTo(COMPLETED);
                    }
                }
                assertThat(source.submit(order)).isEqualTo(COMPLETED);
            }
        }
        assertThat(db.balance(10, 2)).containsExactly(50, 0);
        assertThat(db.balance(11, 1)).containsExactly(180, 0);
        assertThat(db.count("SELECT count(*) FROM outbox WHERE topic IN ('balance:10','balance:11')")).isEqualTo(2);
        db.exec("SELECT * FROM bzn_wallet_apply(bzn_wallet_account_id(7,1024,1))");
        audit();
    }

    @Test
    void failDuringDestinationNotificationRollsBackAndRetriesExactlyOnce() throws Exception {
        var order = new Order(IDS.next(), 15, 16, 2, 25);
        try (var both = owner("both", 15, 16)) {
            var transfers = new WalletTransfers(both);
            assertThat(transfers.submit(order)).isEqualTo(REQUESTED);
            assertThat(transfers.advance(order.id())).isEqualTo(IN_TRANSIT);
            db.exec("""
                    CREATE FUNCTION test_fail_event() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.topic='balance:16' THEN RAISE EXCEPTION 'test event failure'; END IF;
                        RETURN NEW;
                    END
                    $$;
                    CREATE TRIGGER test_fail_event BEFORE INSERT ON outbox
                    FOR EACH ROW EXECUTE FUNCTION test_fail_event();
                    """);
            try {
                assertThatThrownBy(() -> transfers.advance(order.id())).isInstanceOf(SQLException.class)
                        .hasMessageContaining("test event failure");
                assertThat(transfers.submit(order)).isEqualTo(IN_TRANSIT);
                assertThat(db.balance(15, 2)).containsExactly(25, 0);
                assertThat(db.balance(16, 2)).containsExactly(50, 0);
                audit();
            } finally {
                db.exec("DROP TRIGGER test_fail_event ON outbox; DROP FUNCTION test_fail_event()");
            }
            assertThat(transfers.advance(order.id())).isEqualTo(COMPLETED);
            assertThat(transfers.advance(order.id())).isEqualTo(COMPLETED);
            assertThat(db.balance(16, 2)).containsExactly(75, 0);
            assertThat(db.count("SELECT count(*) FROM outbox WHERE topic='balance:16'")).isOne();
            audit();
        }
    }

    @Test
    @SuppressWarnings("try") // Tự dừng bộ quét sau khi đã xác nhận số dư.
    void twoDebitsCannotSpendTheSameFundsAndRecoveryDoesNotNeedTheCaller() throws Exception {
        var one = new Order(IDS.next(), 12, 13, 1, 80);
        var two = new Order(IDS.next(), 12, 14, 1, 80);
        try (var a = owner("source",12); var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var source = new WalletTransfers(a);
            assertThat(source.submit(one)).isEqualTo(REQUESTED);
            assertThat(source.submit(two)).isEqualTo(REQUESTED);
            var x = pool.submit(() -> source.advance(one.id()));
            var y = pool.submit(() -> source.advance(two.id()));
            assertThat(java.util.List.of(x.get(),y.get())).containsExactlyInAnyOrder(IN_TRANSIT, REJECTED);
        }
        assertThat(db.balance(12, 1)).containsExactly(20, 0);
        audit();
        try (var b = owner("receiver",13,14); var worker = new WalletTransfers(b).startRecovery()) {
            long end = System.nanoTime()+TimeUnit.SECONDS.toNanos(5);
            while (db.count("SELECT count(*) FROM wallet_transfer WHERE source_part=12 AND stage='COMPLETED'") == 0
                    && System.nanoTime() < end) Thread.sleep(30);
            assertThat(db.balance(13, 1)[0]+db.balance(14, 1)[0]).isEqualTo(280);
        }
        try (var a = owner("source-after-restart",12)) {
            var source = new WalletTransfers(a);
            assertThat(java.util.List.of(source.submit(one),source.submit(two)))
                    .containsExactlyInAnyOrder(COMPLETED, REJECTED);
        }
        audit();
    }
}
