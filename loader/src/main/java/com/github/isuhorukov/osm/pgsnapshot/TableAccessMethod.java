package com.github.isuhorukov.osm.pgsnapshot;

import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/** Storage for the physical nodes, ways and multipolygon partitions. */
public final class TableAccessMethod {
    public static final TableAccessMethod DEFAULT = new TableAccessMethod(null, null);
    public static final TableAccessMethod CITUS = new TableAccessMethod("columnar", "citus");

    private static final Pattern IDENTIFIER = Pattern.compile("[\\p{L}_][\\p{L}\\p{N}_$-]*");
    private final String name;
    private final String extension;

    private TableAccessMethod(String name, String extension) {
        this.name = name;
        this.extension = extension;
    }

    public static TableAccessMethod fromOptions(boolean columnarStorage, String name, String extension) {
        if (columnarStorage && (name != null || extension != null)) {
            throw new IllegalArgumentException("-columnar_storage can't be combined with -pg_table_am or -pg_table_am_extension");
        }
        if (name == null) {
            if (extension != null) {
                throw new IllegalArgumentException("-pg_table_am_extension requires -pg_table_am");
            }
            return columnarStorage ? CITUS : DEFAULT;
        }
        validateName("-pg_table_am", name);
        if (extension != null) {
            validateName("-pg_table_am_extension", extension);
        }
        return new TableAccessMethod(name, extension);
    }

    private static void validateName(String option, String value) {
        if (!IDENTIFIER.matcher(value).matches() || value.getBytes(StandardCharsets.UTF_8).length > 63) {
            throw new IllegalArgumentException(option + " requires a single PostgreSQL identifier of at most 63 bytes");
        }
    }

    public String usingClause() {
        return name == null ? "" : "USING \"" + name + "\"";
    }

    public String extensionSql() {
        if (this == CITUS) {
            return "CREATE EXTENSION citus;\nALTER SYSTEM SET columnar.compression TO 'none';\nSELECT pg_reload_conf();";
        }
        return extension == null ? "" : "CREATE EXTENSION IF NOT EXISTS \"" + extension + "\";";
    }

    public boolean copyFreeze() {
        return name == null || "heap".equals(name);
    }

    public boolean isCitusColumnar() {
        return "citus".equals(extension) && "columnar".equals(name);
    }
}
