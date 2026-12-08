package com.example.dbapp;

import com.example.dbapp.cluster.SqlResult;
import com.example.dbapp.storage.RowCursor;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MainWiringTest {

    @TempDir
    Path tempDir;

    @Test
    void wiringStartsRestAndRecoversCommittedRowsOnRestart() throws Exception {
        try (Main.Components first = Main.open(tempDir, 0)) {
            first.rest().start();
            first.gateway().execute("CREATE TABLE users (id INT PK, name STRING)").close();
            first.gateway().execute("INSERT INTO users VALUES (1, 'alice')").close();
        }

        try (Main.Components second = Main.open(tempDir, 0)) {
            SqlResult result = second.gateway().executeWithMetadata("SELECT * FROM users");
            assertEquals(List.of("id", "name"), result.columns());
            assertEquals(List.of(List.of(1, "alice")), result.rows());

            try (RowCursor c = second.gateway().execute("SELECT COUNT(*) FROM users")) {
                assertTrue(c.next());
                assertEquals(1L, c.row().values()[0]);
            }
        }
    }
}
